# tencent-us stress test — round 2 (after #23–#26, #28 and streaming gate fix)

Same host/datasets/queries as [`benchmarks-tencent-us.md`](benchmarks-tencent-us.md)
(4 vCPU Ubuntu 24.04 VM, 1M–20M `items` rows, 10k–200k `campaigns`).
Commits: `be1971d` (#23 streaming), `552b6bb` (#26 parallel loader),
`0a595ce` (#24 core stats), `7d985a1` (#24/#25 Go), `68a350c..5926756` (#28
binary snapshot), `d5da54d` + `4cdca05` (streaming gate fix), build-ffi header
stamp.

## Startup, memory, snapshot

20M rows on tencent-us:

| path | ready/wall | peak RSS | notes |
|---|---:|---:|---|
| NDJSON (round 1, pre-#26) | 95.7 s | 5.35 GB | single-threaded parser |
| NDJSON parallel loader (#26) + save snapshot | 64.7 s + 5.2 s save | 4.07 GB | snapshot file 1.5 GB (1,566,062,044 B) |
| **binary snapshot (#28)** | **7.7 s** | **3.62 GB** | 12.4× faster, -32% RSS vs round 1 |

1M rows: NDJSON 3.38 s / 225 MB → snapshot 0.35 s / 197 MB.
Snapshot-loaded query outputs are byte-identical to NDJSON-loaded for all 6
stress queries (1M comparison run).

Engine logical memory at 20M rows: 3.30 GB (round 1) → 2.97 GB (round 2,
accounting/layout changes). `GET /v1/tables/items/stats` latency at 20M:
~57 ms (was ~1 s-class inside the Go per-batch path).

## Query latency (HTTP, p50 / p99 µs · rps) — 20M rows

| query | c=1 before → after | c=4 before → after | c=16 before → after |
|---|---|---|---|
| `filter_eq_in` (status+region IN, limit 100) | 1785/2443·545 → **193/245·5007** | 2667/6319·1353 → **216/655·16046** | 9671/28687·1504 → **610/4495·18456** |
| `conjunction4` (status+region+tag+bid residual, limit 100) | 3019/4407·323 → **2613/3827·374** | 4375/8335·879 → **3875/8255·963** | 16847/51743·872 → **15783/50751·917** |
| `range_region` (range [10,50], limit 100) | 247/324·3955 → **201/354·4725** | 309/812·11657 → **245/747·14298** | 932/3741·15489 → **653/2933·20864** |
| `pk_eq` (id=1234567) | 189/236·5146 → **165/211·5876** | 216/716·15748 → **186/561·18882** | 607/2895·21788 → **460/2339·27397** |
| `join_inner` (limit 10) | 279/381·3477 → **204/286·4728** | 377/1260·9255 → **226/895·15087** | 898/7207·11991 → **690/2653·19380** |
| `join_left` (limit 10) | 302/767·3073 → **201/302·4814** | 374/1280·9101 → **230/740·14904** | 1064/5419·12105 → **657/3353·19585** |

1M rows: `filter_eq_in` c=1 304 → **187 µs**, c=4 403 → **222 µs**;
`conjunction4` 357 → **298 µs**; `range_region` 229 → **179 µs**;
`pk_eq` 184 → **162 µs**; `join_inner` 278 → **196 µs**.

All runs 0 errors. Point/range/join queries are now at 0.16–0.25 ms p50 with
14–27k rps at c=4–16 on 4 vCPU.

Notes on `conjunction4`: the first round-2 pass regressed it to 4.5 ms at
20M rows because the streaming gate used an optimistic residual pass rate
(0.5) and only compared against the driver estimate; at limit 100 it streamed
~42k candidate checks (merge + 2 `contains` + residual per row) instead of
~3 ms of bitmap ANDs. Fixed in `d5da54d`/`4cdca05` (absolute cap of 8k expected
checks + residual pass rate 0.1). It still streams when the residual is cheap
(`conjunction3_notag`: 253 µs p50 at 20M, c=1).

## Batch updates and concurrent updates — 20M rows

`POST /v1/tables/items/rows` (HTTP time, sequential):

| batch size | round 1 | round 2 |
|---:|---:|---:|
| 1 row | 1012 ms | **~58–80 ms** |
| 10 rows | 1004 ms | **58 ms** |
| 100 rows | 972 ms | **60 ms** |
| 1000 rows | 1052 ms | **69 ms** (5.3 ms server apply after JSON/cgo) |
| 10000 rows | 1172 ms | **172 ms** |

The 1-row cost is now dominated by Go JSON validation + cgo + COW snapshot
copy, not by an O(N) stats walk. 1M rows: batch 1000 56 → **15 ms**, batch 10000
137 → **82 ms**.

Concurrent: 3 × 1k-row batches during loadgen `filter_eq_in` c=4 on 20M →
p50 **227 µs**, p99 790 µs, p999 1477 µs, 15124 rps, 0 errors (round 1:
2655/8343/13175 µs, 1201 rps). No read stalls; batches publish atomically.

## Reproduce

```sh
# on tencent-us (datasets in ~/memsieve-data/{1m,5m,10m,20m})
DATASETS="1m 20m" USE_SNAPSHOT=1 bash ~/memsieve-stress/run_stress.sh
DATASETS="20m" bash ~/memsieve-stress/focus.sh
```
