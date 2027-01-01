# memsieve

**Microsecond-level in-memory table engine for multi-attribute filtering, joins and incremental updates.**

`memsieve` is inspired by classic in-memory table engines (in-memory
tables with multiple indexes, snapshots and change observation), reimagined with
a modern Rust core and a Go service layer:

- **Rust core** (`crates/memsieve-core`) — typed columnar tables, multiple
  indexes (primary hash, cluster-sorted, roaring bitmap), conjunction filters,
  FK lookup joins with `inner`/`left` semantics, copy-on-write structural
  sharing for sparse updates, and lock-free reads over immutable `ArcSwap`
  snapshots with a single-writer gate.
- **Rust FFI** (`crates/memsieve-ffi`) — stable C ABI (`cdylib` + `staticlib`,
  cbindgen header) with JSON wire formats, integer error codes, thread-local
  last error, ownership rules and panic containment (`catch_unwind`), so the
  engine can be embedded into any language.
- **Go service** (`go/`) — cgo binding plus HTTP/JSON server with validation,
  body/limit caps, worker-semaphore load shedding, query deadlines, structured
  JSON logs, Prometheus metrics, pprof endpoints and graceful shutdown.

Target workload: ad-serving / targeting style queries — millions of rows kept
hot in memory, per-request filtering by several attributes, an optional lookup
join against a dimension table, and periodic batch updates that never block
readers — with p50 in tens of microseconds and p99 under a millisecond.

## Status

**v0.1.0** — functional end-to-end: core engine, C ABI, Go binding and HTTP
service are implemented and tested (151 Rust tests + Go test suite); see
[`CHANGELOG.md`](CHANGELOG.md). Persistence, replication, auth and observer
callbacks are out of scope for v0.1.0 (see
[`docs/design.md`](docs/design.md) §11).

## Repository layout

```
crates/
  memsieve-core/     Rust library: schema, columnar store, indexes, query, snapshots
    benches/         criterion benchmarks
  memsieve-ffi/      C ABI wrapper (cdylib + staticlib, generated header)
go/
  cmd/memsieve-server/   Go HTTP service (cgo -> libmemsieve_ffi)
  cmd/memsieve-loadgen/  Go load generator with HDR latency histograms
  internal/msffi/        Go cgo binding
  internal/server/       HTTP handlers, middleware, validation, metrics
docs/
  design.md          architecture, data model, query execution, snapshots, limits
  api.md             C ABI, Go binding, JSON wire formats, HTTP endpoints, metrics
  adr/               architecture decision records (0001–0004)
  notes/earlier design.md   what we borrowed/dropped from classic in-memory table engines
  benchmarks.md      criterion and loadgen results (see issue #20)
examples/            sample schema, NDJSON data, queries and batch JSON
scripts/             build-ffi, gen-header, test-ffi-c, loadgen
CHANGELOG.md         release history (Keep a Changelog)
```

## Requirements

- Rust stable toolchain (workspace edition 2021)
- Go 1.22+
- C compiler / linker (cgo, C ABI smoke test)
- Optional: `cbindgen` 0.29.4 (`cargo install cbindgen --locked --version 0.29.4`)
  for regenerating/checking the C header
- Optional: `zig` + `cargo-zigbuild` for cross-compiling the FFI library
  (e.g. Linux x86_64 from macOS; see `scripts/build-ffi.sh`)

## Quickstart (dev)

All commands run from the repository root.

```sh
# Build the Rust workspace and run Rust tests
make build            # cargo build --workspace
make test             # cargo test --workspace (151 tests; 1 ignored measurement)

# Build/stage the C ABI artifacts: dist/include/memsieve.h,
# dist/lib/libmemsieve_ffi.{a,dylib|so}. Required before Go builds/tests.
make ffi-build

# Go build/tests (go-test re-stages the FFI library first)
make go-build         # go build ./...
make go-test          # go test -race ./...

# C ABI smoke test against the static and shared libraries
make ffi-test

# Formatting and lints: fmt = rustfmt check + gofmt; lint = clippy -D warnings + go vet
make fmt
make lint

# Regenerate / verify the committed C header (requires cbindgen)
make header
make header-check
```

`make test` covers the Rust crates only; `make go-test` runs the Go suite
(binding, HTTP server, hardening tests) with the race detector; `make ci` runs
the local CI pipeline (`fmt lint header-check test ffi-build ffi-test go-test`,
requires cbindgen + network for Go modules).

## Quickstart: run the HTTP service

The sample schema and data in `examples/` define an `items` fact table and a
`campaigns` dimension table, small enough to explore by hand. Build the FFI
library and server binary first:

```sh
make ffi-build
mkdir -p go/bin
(cd go && go build -o bin/memsieve-server ./cmd/memsieve-server)
```

Start the server (it creates the tables from `examples/schema.json`, preloads
`examples/data/*.ndjson`, and listens on `127.0.0.1:8080`):

```sh
./go/bin/memsieve-server --addr 127.0.0.1:8080 \
  --schema-file examples/schema.json \
  --data-dir examples/data &
SERVER_PID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:8080/healthz >/dev/null 2>&1 && break
  sleep 0.1
done
```

Query, join, batch-update, inspect stats and metrics, then stop it:

```sh
curl -sS http://127.0.0.1:8080/healthz

# filter + range + rows projection + explain
curl -sS -X POST http://127.0.0.1:8080/v1/query \
  -H 'Content-Type: application/json' \
  -d @examples/query.json

# left lookup join with remote filter; unmatched/inactive campaigns project null
curl -sS -X POST http://127.0.0.1:8080/v1/query \
  -H 'Content-Type: application/json' \
  -d @examples/query_join.json

# apply a batch (upsert id 7, delete id 3)
curl -sS -X POST http://127.0.0.1:8080/v1/tables/items/rows \
  -H 'Content-Type: application/json' \
  -d @examples/batch.json

curl -sS http://127.0.0.1:8080/v1/tables/items/stats
curl -sS http://127.0.0.1:8080/metrics | head

kill $SERVER_PID
wait $SERVER_PID 2>/dev/null || true
```

Expected shapes: `/healthz` returns `{"status":"ok","version":"0.1.0"}`;
`examples/query.json` returns row ids `[0,1,2,3]` (internal dense row ids,
sorted) with `items.id` 1–4 and an `explain` object showing `status = 2` as the
bitmap driver; `examples/query_join.json` returns ids `[0,1,2,3,5]` with
`campaigns.name` `null` for the inactive campaign and the missing campaign;
the batch returns `{"applied":2,"generation":...,"table":"items"}`. Note that
`examples/batch.json` uses only existing `tag32` strings (`"sports"`) — batch
upserts cannot intern new dictionary strings; NDJSON loads can.

Full API reference (C ABI, Go binding, schema/query/explain/batch/stats JSON,
HTTP endpoints, error envelopes, limits, timeouts and metrics) is in
[`docs/api.md`](docs/api.md).

### Fast restarts with binary snapshots

For large datasets, convert the schema + NDJSON data once into a binary
columnar snapshot (`MSNP` format) and load that at startup instead of parsing
NDJSON and rebuilding indexes:

```sh
# One-shot conversion (writes the snapshot and exits without serving):
./go/bin/memsieve-server \
  --schema-file examples/schema.json --data-dir examples/data \
  --save-snapshot /tmp/example.msnap --save-snapshot-only

# Cold start from the snapshot (skips --schema-file/--data-dir):
./go/bin/memsieve-server --addr 127.0.0.1:8080 --snapshot /tmp/example.msnap &
```

`--save-snapshot <path>` without `--save-snapshot-only` saves after startup
preload and then serves normally. Snapshots preserve tables, indexes,
dictionary and catalog generation, are validated with a CRC32 footer, and fail
cleanly on corrupt/truncated/version-mismatched files. On a local 1M-row
dataset this cuts startup from ~2.1 s to ~0.31 s and peak RSS by ~28%; see
[`docs/benchmarks-snapshot.md`](docs/benchmarks-snapshot.md).

## Generate a larger dataset and run benchmarks / loadgen

Use the deterministic generator to write 1M `items` + 10k `campaigns` rows
(seeded; byte-identical for the same arguments), serve it with the same schema
and data-directory flags, and drive it with the Go load generator:

```sh
cargo run --release --example memsieve-gen -- \
  --seed 42 --items 1000000 --campaigns 10000 --out /tmp/memsieve-1m

./go/bin/memsieve-server --addr 127.0.0.1:8080 \
  --schema-file examples/schema.json \
  --data-dir /tmp/memsieve-1m &
SERVER_PID=$!
for _ in $(seq 1 600); do
  curl -sf http://127.0.0.1:8080/healthz >/dev/null 2>&1 && break
  sleep 0.1
done

curl -sS -X POST http://127.0.0.1:8080/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"table":"items","filters":[{"col":"status","op":"eq","value":1},{"col":"region","op":"in","value":[1,7,9]}],"limit":100,"explain":true}'

kill $SERVER_PID
wait $SERVER_PID 2>/dev/null || true
```

`make loadgen` automates the whole flow: it builds the FFI library, server and
`memsieve-loadgen`, generates the dataset if missing (default 1M/10k into
`target/loadgen-data`), starts the server, and runs concurrency levels 1, 4
and 16 with p50/p90/p99/p999 HDR-histogram percentiles. Environment overrides
(`MEMSIERVE_LOADGEN_ITEMS`, `MEMSIERVE_LOADGEN_CAMPAIGNS`,
`MEMSIERVE_LOADGEN_DATA_DIR`, `MEMSIERVE_LOADGEN_PORT`,
`MEMSIERVE_LOADGEN_REGEN=1`, `MEMSIERVE_LOADGEN_SKIP_BUILD=1`) and extra
arguments are passed to `memsieve-loadgen` (`-url`, `-query-file`, `-c`, `-n`,
`-warmup`, `-timeout`, `-json`):

```sh
make loadgen
# or regenerate a quick smoke dataset (smaller size requires regeneration)
MEMSIERVE_LOADGEN_ITEMS=50000 MEMSIERVE_LOADGEN_CAMPAIGNS=1000 \
  MEMSIERVE_LOADGEN_REGEN=1 make loadgen
```

Rust criterion benchmarks live in `crates/memsieve-core/benches/`:

```sh
make bench            # cargo bench --workspace
```

On the reference machine (1M `items`, `limit 100`), core criterion medians are
1.6–2.3 µs for bitmap equality, 0.39 µs for primary-key lookup, 4.1 µs for a
limited bitmap range, 10.5 / 13.3 / 14.2 µs for 2 / 4 / 8-predicate
conjunctions and 25.7 µs for `join/inner`; the HTTP loadgen p50 is ~240 µs for
filters and ~153 µs for joins, dominated by Go/JSON/cgo stack overhead at low
concurrency. Methodology, full tables,
targets-vs-measured status and regression checks are recorded in
[`docs/benchmarks.md`](docs/benchmarks.md).

## Run tests

```sh
make test             # cargo test --workspace (Rust unit/property/golden/FFI)
make ffi-build
make ffi-test         # C11 smoke test: static + shared link/run
make go-test          # go test -race ./... in go/
```

- Rust: naive-scan oracle + proptest parity suites, golden fixtures, index
  invariant checks, snapshot isolation, structural sharing allocation test
  (`cargo test -p memsieve-core -- --ignored` also runs the 1M-row bitmap
  footprint measurement).
- FFI: C header syntax check, round trips, error-code mapping, ownership/leak
  test.
- Go: binding tests, HTTP integration flow, limits/timeouts/load shedding,
  panic recovery, gzip/metrics, graceful shutdown.

## Design and decisions

- [`docs/design.md`](docs/design.md) — architecture, data model, index
  formats, planner behaviour, snapshot/MVCC model, FFI/Go layers, testing,
  measured memory/latency and known limitations.
- [`docs/api.md`](docs/api.md) — C ABI, Go binding, JSON wire formats, HTTP
  endpoints, config, limits, error envelopes and Prometheus metrics.
- [`docs/adr/0001-snapshot-mvcc.md`](docs/adr/0001-snapshot-mvcc.md) — ArcSwap
  snapshots vs locks and earlier design `version_manager`.
- [`docs/adr/0002-bitmap-filtering.md`](docs/adr/0002-bitmap-filtering.md) —
  roaring postings vs COW B+ tree, planner trade-offs, structural sharing.
- [`docs/adr/0003-rust-core-go-service.md`](docs/adr/0003-rust-core-go-service.md) —
  Rust core + Go service over static C ABI, panic policy, cgo timeouts.
- [`docs/adr/0004-ffi-json-wire.md`](docs/adr/0004-ffi-json-wire.md) — JSON at
  the FFI boundary, error and ownership model.
- [`docs/notes/earlier design.md`](docs/notes/earlier design.md) — what was borrowed from
  classic in-memory table engines and what was deliberately dropped.

## License

MIT — see [`LICENSE`](LICENSE).
