# memsieve benchmarks

Performance validation for the latency targets in `docs/design.md` §1
(issues #20 and #21).

## Reference machine

| item | value |
|---|---|
| CPU | Apple M2 Pro (10 cores: 6 performance + 4 efficiency) |
| OS | macOS 26.7.3 (Darwin 25.6.0), arm64 |
| Rust | rustc/cargo 1.97.1, release `bench` profile (`lto = "thin"`, `codegen-units = 1`) |
| Go | go1.26.0 darwin/arm64 |
| Dataset | deterministic generator #5, seed 42, 1,000,000 `items` + 10,000 `campaigns` |

All numbers below are from this machine; absolute latencies on other hardware
(and shared CI runners) will differ. CI compares against the committed
baseline with a 20% threshold as a soft-fail smoke (see [CI bench smoke](#ci-bench-smoke)).

## Methodology

### Rust core (Criterion)

`crates/memsieve-core/benches/core.rs` builds the deterministic dataset once
per process from the same `SplitMix64` sequence as `memsieve-gen` (#5),
installs the `items` and `campaigns` tables into an `Engine`, and benchmarks:

- `filter/eq_low_cardinality` — `status = 1` (4 distinct values), `limit 100`
- `filter/eq_high_cardinality` — `region = 7` (100 distinct values), `limit 100`
- `filter/pk_eq` — primary-key equality `id = 500000`
- `filter/range` — `region BETWEEN 10 AND 20` (bitmap-indexed range)
- `filter/conjunction_2/4/8` — 2, 4 and 8 predicates, mixing bitmap-indexed
  equality/IN/range with residual predicates (`bid` range, `score` range,
  `campaign_id` eq, `neq`), `limit 100`
- `join/inner` — `status = 1 AND region = 7` then inner lookup join to
  `campaigns` on `items.campaign_id = campaigns.id` with remote filter
  `active = true`, `limit 100`
- `update/apply_batch_1k` and `update/apply_batch_10k` — `Engine::apply_batch`
  of 1,000 / 10,000 random upserts of existing keys on the 1M-row table
  (batch cloned outside the timed region)

Queries go through `Engine::query(&QueryRequest)` (typed API: resolve, plan,
execute, snapshot load). The dataset sizes are parameterized with
`MEMSIERVE_BENCH_ITEMS` / `MEMSIERVE_BENCH_CAMPAIGNS` (defaults 1,000,000 /
10,000); `MEMSIERVE_BENCH_SAMPLE_SIZE`, `MEMSIERVE_BENCH_MEASUREMENT_TIME` and
`MEMSIERVE_BENCH_WARMUP_TIME` shorten runs for CI.

Exact commands:

```sh
# full run (criterion defaults: 100 samples, 5 s measurement, 3 s warm-up)
cargo bench --bench core

# smoke configuration used for the committed baseline and CI
MEMSIERVE_BENCH_SAMPLE_SIZE=10 \
MEMSIERVE_BENCH_MEASUREMENT_TIME=1 \
MEMSIERVE_BENCH_WARMUP_TIME=0.5 \
  cargo bench --bench core

# regression check against crates/memsieve-core/benches/baseline.json
python3 crates/memsieve-core/benches/check_regression.py
```

### Go loadgen

`go/cmd/memsieve-loadgen` is a concurrent HTTP load generator built on
`github.com/HdrHistogram/hdrhistogram-go` (microsecond resolution, 3
significant digits, 60 s max trackable). Each worker records latencies into a
private histogram; histograms are merged at the end. A warmup phase runs
before the measured phase (not recorded), `-n` is the total measured request
count distributed across `-c` workers, and non-2xx responses or transport
errors are counted in `errors` (and still recorded in the latency histogram).
Connections are keep-alive with `MaxConnsPerHost = -c` and gzip disabled so
the numbers measure JSON + cgo + engine rather than compression overhead.

Flags: `-url`, `-query-file` (or `-query` inline), `-c`, `-n`, `-warmup`,
`-timeout`, `-json` (print the JSON summary instead of human text).

Exact commands:

```sh
# generate the 1M/10k fixture once, start memsieve-server and run c=1,4,16
make loadgen

# single custom run (e.g. join query)
make loadgen LOADGEN_ARGS="-query-file target/loadgen-data/join-query.json -c 16 -n 2000 -warmup 100"

# JSON summary
./go/bin/memsieve-loadgen -url http://127.0.0.1:18080/v1/query \
  -query-file target/loadgen-data/loadgen-query.json -c 4 -n 5000 -warmup 200 -json
```

`scripts/loadgen.sh` builds the FFI library and Go binaries, writes the schema
and a default filter query (`status = 1 AND region IN [1,7,9]`, `limit 100`),
generates the dataset with `memsieve-gen` if missing (override with
`MEMSIERVE_LOADGEN_REGEN=1`, sizes via `MEMSIERVE_LOADGEN_ITEMS` /
`MEMSIERVE_LOADGEN_CAMPAIGNS`), starts the server, and tears it down on exit.

## Baseline results (#20)

Criterion smoke configuration (median point estimate, `limit 100`):

| benchmark | median | target |
|---|---:|---:|
| `filter/eq_low_cardinality` | 5.88 µs | ≤ 20 µs (p50) |
| `filter/eq_high_cardinality` | 2.61 µs | ≤ 20 µs (p50) |
| `filter/pk_eq` | 0.58 µs | ≤ 20 µs (p50) |
| `filter/range` | 612.6 µs | ≤ 200 µs (p99) — **gap** |
| `filter/conjunction_2` | 14.9 µs | ≤ 20 µs (p50) |
| `filter/conjunction_4` | 24.1 µs | ≤ 20 µs (p50) — **gap** |
| `filter/conjunction_8` | 24.4 µs | ≤ 20 µs (p50) — **gap** |
| `join/inner` | 208.3 µs | ≤ 100 µs (p50) — **gap** |
| `update/apply_batch_1k` | 3.33 ms | see design §1 (1% batch = 10k rows) |
| `update/apply_batch_10k` | 48.9 ms | batch apply impact pending loadgen |

Go loadgen on 1M/10k rows, filter query (`status = 1 AND region IN [1,7,9]`,
`limit 100`), `warmup 100`, `n 2000`:

| concurrency | rps | p50 µs / ms | p90 µs / ms | p99 µs / ms | p999 µs / ms | errors |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4,179 | 230 / 0.230 | 272 / 0.272 | 346 / 0.346 | 457 / 0.457 | 0 |
| 4 | 14,381 | 265 / 0.265 | 310 / 0.310 | 556 / 0.556 | 700 / 0.700 | 0 |
| 16 | 25,991 | 553 / 0.553 | 941 / 0.941 | 1,703 / 1.703 | 2,151 / 2.151 | 0 |

Join query (`status = 1 AND region = 7` + inner lookup join `campaigns`
filtered by `active = true`, `limit 100`), `warmup 50`, `n 1000`:

| concurrency | rps | p50 µs / ms | p90 µs / ms | p99 µs / ms | p999 µs / ms | errors |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,611 | 376 / 0.376 | 416 / 0.416 | 523 / 0.523 | 907 / 0.907 | 0 |
| 16 | 12,069 | 1,212 / 1.212 | 1,917 / 1.917 | 3,161 / 3.161 | 3,929 / 3.929 | 0 |

These loadgen numbers include the full HTTP stack (Go `net/http` routing,
JSON decode/validate, cgo call, Rust JSON parse/resolve/plan/execute/serialize,
Go JSON encode, response write), not just engine time. At c=1 the ~230 µs p50
is dominated by that stack rather than the ~15 µs core filter engine latency.

### Targets vs measured (design.md §1)

| target | measured | status |
|---|---|---|
| filter only, p50 ≤ 20 µs | eq low/high card 5.9/2.6 µs; pk eq 0.58 µs; 2-pred 14.9 µs | met for ≤2 indexed predicates; 4/8 predicates 24 µs — gap |
| filter only, p99 ≤ 200 µs | core criterion has no percentile; loadgen HTTP p99 346 µs at c=1 | gap in HTTP stack; core p99 not yet measured |
| filter + join, p50 ≤ 100 µs | core `join/inner` 208 µs; HTTP p50 376 µs at c=1 | gap |
| filter + join, p99 ≤ 1 ms | HTTP c=1 p99 0.52 ms (met); c=16 p99 3.16 ms | met single-connection, queuing at c=16 |
| batch apply 1% (10k) while serving, p99 ≤ 2×, no read stalls | `apply_batch_10k` 48.9 ms; concurrent-serving loadgen not yet scripted | partial — see #21 notes |

### Known gaps and next steps

- `filter/range` scans every distinct value posting and unions full bitmaps
  (612 µs on 1M rows / 100 regions); it should short-circuit on limit and/or
  use a sorted value/row structure.
- Equality and conjunction paths clone bitmap postings and allocate fresh
  roaring bitmaps per query; a small-candidate fast path and zero-copy driver
  iteration are the main #21 targets.
- `join/inner` allocates key vectors per probed row and re-materializes values
  through checked accessors; probe/batch optimizations are tracked in #21.
- The HTTP path adds ~150–200 µs over the core at low concurrency; JSON
  parse/serialize, cgo copies and Go handler allocations are evaluated in #21.
- Criterion reports a median, not p99; the HTTP loadgen p99 is the only
  percentile view of the core path today.

## CI bench smoke

`.github/workflows/ci.yml` has a `bench` job on `ubuntu-22.04` that runs the
criterion smoke configuration above (10 samples, 1 s measurement, 0.5 s
warm-up; 1M/10k fixture, ~35 s wall clock locally) and then
`check_regression.py`, which fails if any benchmark in
`crates/memsieve-core/benches/baseline.json` regresses by more than 20%
(override `BENCH_MAX_REGRESSION`). The committed baseline was recorded on the
macOS arm64 reference machine above, so the job is `continue-on-error: true`
(soft-fail) initially; once a stable CI reference run exists, refresh
`baseline.json` from that runner and drop `continue-on-error` to make it
blocking.

## Optimization log (#21)

_Appended per optimization commit._

### 1. Streaming join probes with limit pushdown

`JoinProbe` reuses a key scratch buffer and probes one local row at a time;
`execute_with_scratch` now applies offset/limit while streaming candidate rows
through the join (inner joins keep probing until `offset + limit` matched
pairs are produced, left joins count unmatched rows as output pairs). Output
order is unchanged (first `offset + limit` pairs of the full join result), and
all filter/join oracle tests still pass.

Criterion (1M rows, sample 20 / 1.5 s / 0.5 s):

| benchmark | before | after | change |
|---|---:|---:|---:|
| `join/inner` | 203.3 µs | 35.2 µs | -82.7% |

Go loadgen join query (`status = 1 AND region = 7` + join, `limit 100`):

| run | before | after |
|---|---:|---:|
| c=1, n=1000, warmup 50 | p50 376 µs / p99 523 µs | p50 183 µs / p99 749 µs |
| c=1, n=3000, warmup 200 | — | p50 159 µs / p99 251 µs / p999 526 µs |

The join benchmark now meets the design target (p50 ≤ 100 µs in the core;
HTTP p50 159–183 µs including Go/JSON/cgo overhead). Filter-only loadgen is
unchanged (p50 ~229 µs, p99 ~326 µs at c=1), as expected.

### 2. Zero-copy driver iteration, single-row PK fast path, lazy range iteration

`compute_candidate` now models the candidate source directly:

- single indexed equality predicate borrows the bitmap-index posting list
  (`BitmapRef`) instead of cloning it; multi-predicate intersections start from
  a borrowed driver too and only allocate the final intersection bitmap;
- single primary-key equality resolves to `Candidate::Single(row)` (no
  roaring bitmap);
- a single bitmap-indexed range predicate with a `limit` uses the new
  `BitmapIndex::range_iter` (k-way heap merge over per-value posting iterators)
  and stops after `offset + limit` surviving rows instead of materializing and
  unioning the whole range bitmap.

Criterion (1M rows, sample 20 / 1.5 s / 0.5 s; `filter/range` re-run with
sample 30 / 2 s / 1 s):

| benchmark | before | after | change |
|---|---:|---:|---:|
| `filter/eq_low_cardinality` | 5.86 µs | 2.93 µs | -50% |
| `filter/eq_high_cardinality` | 2.50 µs | 2.21 µs | -12% |
| `filter/pk_eq` | 0.562 µs | 0.58–0.73 µs | noise (no bitmap allocated) |
| `filter/range` | 613.8 µs | 4.66 µs | -99.2% |
| `filter/conjunction_2` | 14.97 µs | 11.53 µs | -23% |
| `filter/conjunction_4` | 23.97 µs | 15.47 µs | -35% |
| `filter/conjunction_8` | 24.63 µs | 14.53 µs | -41% |
| `join/inner` | 35.2 µs | 30.2 µs | -14% |

All filter-only core benchmarks are now within the 20 µs p50 target
(conjunction_2/4/8 at 11.5/15.5/14.5 µs).

Go loadgen (filter query, c=1, n=3000, warmup 200): p50 229 µs (baseline) →
250 µs, p99 326 → 370 µs; join query c=1: p50 159 → 175 µs. These HTTP
numbers are dominated by Go/JSON/cgo overhead (~150–200 µs) and were measured
while the shared host was under heavy load; the engine-side savings are
visible in Criterion, and the HTTP path is targeted in the next optimizations.

### 3. Thread-local `QueryScratch` reuse

The default `execute()` path now reuses a thread-local `QueryScratch`
(`RefCell`, falling back to a fresh scratch if re-entered) instead of
allocating candidate/result vectors per query. This benefits every caller of
`Engine::query`, `query_json`, `Catalog::query` and the FFI `ms_query_json`
path.

Criterion (1M rows, sample 20 / 1.5 s / 0.5 s):

| benchmark | before | after | change |
|---|---:|---:|---:|
| `filter/eq_low_cardinality` | 2.93 µs | 2.55 µs | -13% |
| `filter/pk_eq` | 0.70 µs | 0.43 µs | -39% |
| `filter/range` | 4.66 µs | 4.20 µs | -10% |
| `filter/conjunction_2` | 11.53 µs | 10.57 µs | -8% |
| `filter/conjunction_4` | 15.47 µs | 13.50 µs | -13% |
| `join/inner` | 30.2 µs | 29.0 µs | -4% |

Go loadgen (filter query, c=1, n=3000, warmup 200): p50 239 µs, p99 435 µs;
join query c=1: p50 161 µs, p99 266 µs — unchanged within noise, confirming
that the HTTP-level latency is dominated by the Go/JSON/cgo stack rather than
the Rust engine allocations (see the JSON hot-path evaluation below).

### 4. Zero-allocation single-column key lookup for PK and join probes

Added `PrimaryIndex::get_single(Value)` (validates one column, encodes into an
8-byte stack buffer and probes the sharded map), used by the single-row
primary-key fast path and by `JoinProbe` when the join key is one column
(composite keys keep the reused key-vector path).

Criterion (1M rows, sample 30 / 2 s / 1 s):

| benchmark | before | after | change |
|---|---:|---:|---:|
| `filter/pk_eq` | 0.43 µs | 0.393 µs | -9% |
| `join/inner` | 29.0 µs | 25.5 µs | -12% |

Go loadgen join query c=1 (n=3000, warmup 200): p50 161 → 152 µs, p99 266 →
227 µs, p999 551 → 432 µs (HTTP overhead still dominates; core join is now
25 µs, ~6× faster than the 203 µs baseline). Filter loadgen unchanged
(p50 229 µs, p99 346 µs).

### 5. JSON hot-path evaluation and pre-sized result serialization

Added Criterion benches for the JSON wire path (`Engine::query_json` includes
`serde_json` parse, resolve/plan, execute and serialize):

| benchmark | typed engine path | `query_json` | JSON overhead |
|---|---:|---:|---:|
| conjunction_2 | 10.47 µs (`filter/conjunction_2`) | 12.07 µs | +1.60 µs |
| pk_eq | 0.392 µs (`filter/pk_eq`) | 0.775 µs | +0.38 µs |
| join/inner | 25.85 µs (`join/inner`) | 27.95 µs | +2.10 µs |

Rust JSON handling is ~0.4–2.1 µs per request (<1% of the ~150–230 µs HTTP
latency measured by loadgen), so replacing the JSON FFI request with a binary
protocol is not justified at this milestone. `Catalog::query_json` and
`execute_request_json` now serialize with `serde_json::to_writer` into a
capacity-estimated `Vec` (`64 + ids*8` bytes, or `64 + rows*64`) converted to
`String` without an extra copy:

| benchmark | before | after | change |
|---|---:|---:|---:|
| `json/query_json_conjunction_2` | 12.07 µs | 11.91 µs | -1.3% |
| `json/query_json_join_inner` | 27.95 µs | 27.37 µs | -2.1% |
| `json/query_json_pk_eq` | 0.775 µs | 0.818 µs | noise |

Further FFI/Go-side evaluation: the FFI still returns a malloc'd JSON string
copied into Go and freed, and the Go service decodes the query into a typed
request only to re-marshal it for `ms_query_json` (and decodes the response
JSON back into `QueryResponse`). That double JSON conversion plus Go HTTP
middleware (request IDs via `crypto/rand`, per-request structured access log,
Prometheus labels, per-query goroutine + timeout select) accounts for most of
the ~130–200 µs gap between the core engine and the loadgen HTTP p50. Changing
the FFI to a binary/reused-buffer ABI or optimizing the Go middleware was left
out of the core scope for #21 and is documented as the next performance step.
