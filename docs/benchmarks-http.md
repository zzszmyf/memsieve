# HTTP / FFI path benchmarks (issue #25 and Go part of #24)

Local measurements of the Go HTTP service and Rust FFI boundary after the
raw-JSON pass-through, access-log gating, middleware/allocation reductions and
cached-stats changes. The tencent-us baseline that motivated the work is in
[`benchmarks-tencent-us.md`](benchmarks-tencent-us.md).

## Environment and methodology

- Host: local macOS arm64 development machine, Go 1.26.0, rustc release FFI
  (`dist/lib/libmemsieve_ffi.a` rebuilt from the workspace at the time of the
  run).
- Dataset: 1,000,000 `items` / 10,000 `campaigns`, seed 42, generated with
  `memsieve-gen` (`/tmp/ms-bench-data`, schema from `scripts/loadgen.sh`).
- Server flags: `--addr 127.0.0.1:1808x --schema-file .../schema.json
  --data-dir /tmp/ms-bench-data --log-level warn --max-body-bytes 67108864`.
- Baseline: server code at commit `d848571` (before this change) built in a
  separate worktree and linked against the **same** staged FFI library as the
  new server, so the A/B comparison isolates the Go HTTP/FFI-wrapper changes.
- Driver: `go/bin/memsieve-loadgen`, HTTP/1.1 keep-alive, `n=20000`,
  `warmup=1000`, concurrency `c ∈ {1, 4, 16}`. Three interleaved rounds
  (base, after, base, after, ...) per cell; numbers below are medians. All runs
  had **0 errors**.
- Queries (`/tmp/ms-bench-data/*.json`):
  - `pk_eq`: `{"table":"items","filters":[{"col":"id","op":"eq","value":1234567}],"limit":1}`
  - `filter_eq_in`: `status = 1 AND region IN [1,7,9]`, `limit: 100`
  - `join_inner`: `status = 1` inner-joined with `campaigns` on
    `campaign_id = campaigns.id`, remote filter `active = true`, `limit: 10`
- The host was shared with other background workloads, so absolute latency and
  throughput are noisy (especially at `c=16`); the interleaved design is meant
  to keep the relative comparison meaningful. Both servers were fresh and
  loaded with identical data.

## Latency before/after (µs unless noted)

Cells are `p50 / p99 µs · rps` (medians of 3 interleaved rounds).

| query | c | baseline p50/p99 · rps | after p50/p99 · rps | p50 delta |
|---|---:|---|---|---:|
| pk_eq | 1 | 111 / 515 · 7078 | 93 / 257 · 9660 | -16.2% |
| pk_eq | 4 | 168 / 903 · 18559 | 141 / 952 · 19156 | -16.1% |
| pk_eq | 16 | 349 / 2605 · 33661 | 347 / 3117 · 28752 | -0.6% |
| filter_eq_in | 1 | 147 / 527 · 6041 | 112 / 665 · 6919 | -23.8% |
| filter_eq_in | 4 | 197 / 1139 · 13991 | 161 / 771 · 19743 | -18.3% |
| filter_eq_in | 16 | 482 / 4319 · 20755 | 389 / 3531 · 27576 | -19.3% |
| join_inner | 1 | 125 / 693 · 6118 | 105 / 313 · 8544 | -16.0% |
| join_inner | 4 | 172 / 814 · 18618 | 165 / 955 · 17248 | -4.1% |
| join_inner | 16 | 407 / 3367 · 27753 | 413 / 3647 · 27686 | +1.5% |

An earlier 2-round run on the same host (`n=20000`, `warmup=1000`, baseline
linked against the pre-#23 core library) gave the same picture:
`pk_eq` c=1 103→90.5 µs (-12%), c=4 151.5→131.5 µs (-13%);
`filter_eq_in` c=1 142.5→111.5 µs (-22%), c=4 182.5→160 µs (-12%),
c=16 483.5→391.5 µs (-19%); `join_inner` c=1 116.5→97.5 µs (-16%),
c=4 145.5→135 µs (-7%). Point-query p50 at c=1 is below the 100 µs target
locally (85–93 µs). At higher concurrency the shared host's scheduler/network
overhead dominates and the improvement shrinks or is lost in noise; the
tencent-us baseline was 184 µs p50 at c=1 (`pk_eq`), so the same 15–25%
reduction should put the remote host around 145–155 µs. Reaching ≤100 µs on
the remote host would require cutting the remaining `net/http`/syscall floor
(see profile below), not the Go handler logic.

## CPU profile breakdown (pk_eq, c=4, 4 s CPU profile)

Captured with `GET /debug/pprof/profile?seconds=4` while loadgen drove the
server; both profiles taken under the same driver pattern.

| component | baseline (4.10 s, 9.23 s samples) | after (4.11 s, 8.19 s samples) |
|---|---:|---:|
| `syscall.rawsyscalln` (socket read/write, etc.) | 3.62 s (39.2%) | 3.29 s (40.2%) |
| runtime scheduling / parking (`pthread_cond_*`, `kevent`, `usleep`) | ~3.71 s (40.2%) | ~3.54 s (43.2%) |
| cgo call boundary (`runtime.cgocall`, C helper) | 0.14 s (1.5%) | 0.16 s (2.0%) |
| `encoding/json` request decode + response/request encode | 0.23 s decode + 0.19 s marshal (~4.5% at least) | only strict validation decode: 0.11 s (1.3%) |
| `handleQuery` cumulative | 0.31 s (3.4%) | 0.29 s (3.5%, including cgo) |
| `QueryJSON` / `QueryRawJSON` cumulative | 0.35 s (3.8%) | 0.19 s (2.3%) |
| `accessLogMiddleware` / `observeMiddleware` cumulative | 0.39 s incl. inner | 0.35 s incl. inner |

Findings:

1. The remaining fixed cost is dominated by kernel socket syscalls and Go
   runtime scheduling around `net/http`; the server package itself plus the FFI
   wrapper account for only ~5–8% of sampled CPU. Removing JSON re-encoding
   removed the visible `encoding/json.Marshal` / `Unmarshal` stacks and cut
   total server CPU samples for the same workload by ~11%.
2. cgo itself (`ms_go_query_bytes` + `ms_query_json`) is ~1.5–2% of server CPU;
   the FFI call is not the dominant cost, so a length-based Rust FFI ABI was
   not added. The Go wrapper now copies the response once from the C buffer
   with `C.GoBytes` and avoids the intermediate Go `string`.
3. Request-body reading now uses the known `Content-Length` to allocate one
   right-sized buffer (instead of `io.ReadAll`'s 512-byte growth) and the
   query worker's response is written with one `Write` of the raw FFI bytes.
4. Access logging at `--log-level info` (the old default behavior) was a large
   CPU consumer; with the new debug-only default, info-level logging has no
   per-request cost unless `--access-log` / `MEMSIERVE_ACCESS_LOG=true` is set.

Access-log level experiment (`pk_eq`, c=1, n=5000, warmup=500, 1M rows, logs
to a file, both servers started with `--log-level info`):

| server | p50 µs | p99 µs | rps |
|---|---:|---:|---:|
| baseline (logs every request at info) | 101 | 255 | 9110 |
| after (default: access logs debug-only) | 85 | 165 | 10996 |

## Batch apply: O(N) stats removal (issue #24, Go side)

`handleRows` previously called `metrics.updateGauges(st)` after every apply,
which calls `Engine::stats()` → Rust `memory_usage()` walking all rows
(~1 s at 20M rows, ~35 ms at 1M rows). The Go handler now:

- calls `ApplyBatchJSON` (raw body bytes, no Go re-marshal),
- takes the response `generation` from the new O(1) FFI
  `ms_engine_generation` (`Engine::snapshot().generation()`),
- updates `memsieve_engine_generation` from that cheap value, and
- never calls `Stats()` on the batch path; `/metrics` refreshes the expensive
  gauges through a TTL-cached Prometheus collector (`--stats-cache-ttl`,
  default 5 s), and `GET /v1/tables/{table}/stats` still calls `Stats()`
  directly for fresh data.

1M-row dataset, sequential HTTP POST to `/v1/tables/items/rows` (medians of
3 interleaved requests after warmup; each upsert reuses existing tags):

| batch | baseline | after | speedup |
|---|---:|---:|---:|
| 1,000 rows | 45.1 ms | 8.5 ms | 5.3× |
| 1 row | 35.9 ms | 2.5 ms | 14.4× |

The remaining cost is the incremental Rust batch apply/publication (plus HTTP
and JSON parsing on the server); the row-count-proportional `Stats()` walk is
gone from the Go HTTP path. On tencent-us the same path was ~1.0 s for both
1-row and 10k-row batches at 20M rows; the Rust-side `memory_usage()` work is
handled by the core part of #24.

A Go regression test (`TestBatchApplyAvoidsStatsAndCachesMetrics`) wraps the
engine with a counting `Stats()` method and asserts: 0 `Stats` calls for
`POST /v1/tables`, 0 for `POST .../rows`, 1 per TTL window for `/metrics`,
and 1 for `GET /v1/tables/{table}/stats`.

## Tests

```sh
cd go && go vet ./... && go test -race ./...
# ok cmd/memsieve-loadgen, cmd/memsieve-server, internal/msffi, internal/server
```

## Reproduce

```sh
# 1M-row dataset + schema
cargo build --release --example memsieve-gen
./target/release/examples/memsieve-gen --seed 42 --items 1000000 --campaigns 10000 \
  --out /tmp/ms-bench-data
# write the schema from scripts/loadgen.sh to /tmp/ms-bench-data/schema.json

# build server + loadgen (after FFI is staged with ./scripts/build-ffi.sh)
(cd go && go build -o bin/memsieve-server ./cmd/memsieve-server && \
            go build -o bin/memsieve-loadgen ./cmd/memsieve-loadgen)

./go/bin/memsieve-server --addr 127.0.0.1:18080 \
  --schema-file /tmp/ms-bench-data/schema.json --data-dir /tmp/ms-bench-data \
  --log-level warn --max-body-bytes 67108864 &

./go/bin/memsieve-loadgen -url http://127.0.0.1:18080/v1/query \
  -query-file /tmp/ms-bench-data/pk_eq.json -c 4 -n 20000 -warmup 1000

# profile while driving load
curl -s 'http://127.0.0.1:18080/debug/pprof/profile?seconds=4' -o cpu.pb.gz
go tool pprof -top cpu.pb.gz
```

## Analysis and remaining limits

- `net/http` parsing + loopback socket syscalls + Go scheduler are now the
  dominant cost (~80% of sampled server CPU); the Go handler validation and
  FFI call are a small fraction. Further HTTP latency reductions would require
  a different serving path (e.g. raw TCP/HTTP fast path or HTTP/2/keep-alive
  tuning) rather than more JSON or middleware work.
- Request validation still decodes the body into `msffi.QueryRequest` to
  preserve the exact strict-decoder / unknown-field / type error semantics
  (`400 invalid_json`); the decoded struct is no longer re-marshalled and the
  response is no longer decoded/re-encoded.
- `format: "arrays"` still needs a response reshape (it is not the hot path),
  so it re-encodes the transformed response; `ids`/`rows` are raw pass-through.
- `memsieve_engine_live_snapshots` may lag by up to `--stats-cache-ttl`
  because it comes from the cached `Stats()` snapshot; generation is updated
  on every create/batch via the O(1) accessor.
- The local host is shared/noisy; treat the `c=16` numbers as directional.
  Tencent-us re-measurement is warranted after deployment.
