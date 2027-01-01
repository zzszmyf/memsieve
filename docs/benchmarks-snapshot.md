# Binary snapshot benchmarks (issue #28)

Cold-start comparison of the NDJSON preload path (`--schema-file` +
`--data-dir`, after #26) versus the binary columnar snapshot path (`--snapshot`,
format `MSNP` v1) on the deterministic generated dataset (`memsieve-gen`,
`--seed 42`).

## Environment and commands

- **Hardware**: Apple M2 Pro, 16 GiB RAM, macOS 26.7.3 (arm64), local APFS SSD.
- **Toolchain**: rustc 1.97.1, go1.26.0 darwin/arm64; release builds
  (`make ffi-build`, `go build -o go/bin/memsieve-server ./cmd/memsieve-server`).
- **Server flags**:
  - NDJSON: `memsieve-server --addr 127.0.0.1:<port> --schema-file <data>/schema.json --data-dir <data> --log-level info`
  - Snapshot: `memsieve-server --addr 127.0.0.1:<port> --snapshot <data>/<file>.msnap --log-level info`
- **Load time**: `elapsed_ms` logged by the server around
  `server.PreloadDataDir` (NDJSON) or `msffi.OpenSnapshot` (snapshot); wall
  `real` and peak RSS (`maximum resident set size`, macOS reports bytes) come
  from `/usr/bin/time -l`. Each server run was stopped with `SIGTERM` after
  `/healthz` first succeeded. All runs are warm page-cache runs on an otherwise
  idle machine; times vary between runs (see the per-run table).
- **Dataset generation**:

  ```sh
  cargo run --release --example memsieve-gen -- \
    --seed 42 --items 1000000 --campaigns 10000 --out /tmp/ms-snap-data
  cargo run --release --example memsieve-gen -- \
    --seed 42 --items 5000000 --campaigns 10000 --out /tmp/ms-snap-data5m
  ```

- **Snapshot creation** (from the NDJSON-preloaded engine, one-shot):

  ```sh
  memsieve-server \
    --schema-file /tmp/ms-snap-data/schema.json \
    --data-dir /tmp/ms-snap-data \
    --save-snapshot /tmp/ms-snap-data/1m.msnap \
    --save-snapshot-only --log-level info
  ```

## 1M rows (`items` 1,000,000 + `campaigns` 10,000)

Input NDJSON: `items.ndjson` 100,566,843 B + `campaigns.ndjson` 662,691 B
= 101,229,534 B (96.5 MiB). Snapshot file: **78,463,612 B (74.8 MiB)**,
22.5% smaller than the NDJSON input.

### Save (from NDJSON-preloaded engine)

| phase | time | peak RSS |
|---|---:|---:|
| NDJSON preload (`elapsed_ms` 1957) | 1.96 s | — |
| snapshot save (`elapsed_ms` 581) | 0.58 s | — |
| whole `--save-snapshot-only` process (load + save) | 2.70 s real | 315,686,912 B (301.1 MiB) |

Saving streams from an immutable catalog snapshot through a 1 MiB buffer to a
temporary sibling file and renames on success; it does not hold a serialized
copy in memory. Peak RSS matches the NDJSON preload alone (the save path adds
no measurable peak).

### NDJSON load vs snapshot load (3 warm runs each)

| path | run | load `elapsed_ms` | wall `real` | peak RSS |
|---|---|---:|---:|---:|
| NDJSON | 1 | 1913 | 2.11 s | 334,217,216 B (318.7 MiB) |
| NDJSON | 2 | 1901 | 2.07 s | 335,708,160 B (320.2 MiB) |
| NDJSON | 3 | 1790 | 1.95 s | 317,358,080 B (302.7 MiB) |
| snapshot | 1 | 215 | 0.31 s | 239,861,760 B (228.8 MiB) |
| snapshot | 2 | 187 | 0.31 s | 239,665,152 B (228.6 MiB) |
| snapshot | 3 | 188 | 0.28 s | 239,566,848 B (228.5 MiB) |

Median comparison (1M rows):

| metric | NDJSON | snapshot | improvement |
|---|---:|---:|---:|
| load time (`elapsed_ms`) | 1901 ms | 188 ms | **10.1x faster** |
| process wall to ready | 2.07 s | 0.31 s | **6.7x faster** |
| peak RSS | 318.7 MiB | 228.6 MiB | **-28.3%** (90.1 MiB less) |

A cold first run (binary not yet in page cache) took 7.70 s wall / 3.47 s load
elapsed for NDJSON; repeated warm runs are reported above.

## 5M rows (`items` 5,000,000 + `campaigns` 10,000)

Input NDJSON: `items.ndjson` 507,277,773 B + `campaigns.ndjson` 662,691 B
= 507,940,464 B (484.4 MiB). Snapshot file: **389,482,756 B (371.4 MiB)**,
23.3% smaller than the NDJSON input.

### Save (from NDJSON-preloaded engine)

| phase | time | peak RSS |
|---|---:|---:|
| NDJSON preload (`elapsed_ms` 21924) | 21.92 s | — |
| snapshot save (`elapsed_ms` 3264) | 3.26 s | — |
| whole `--save-snapshot-only` process (load + save) | 26.05 s real | 1,306,673,152 B (1246.1 MiB) |

### NDJSON load vs snapshot load

| path | run | load `elapsed_ms` | wall `real` | peak RSS |
|---|---|---:|---:|---:|
| NDJSON | 1 (load-only server) | 26770 | 27.68 s | 1,314,816,000 B (1253.9 MiB) |
| snapshot | 1 | 1110 | 1.63 s | 1,030,307,840 B (982.6 MiB) |
| snapshot | 2 | 893 | 1.56 s | 1,087,979,520 B (1037.6 MiB) |

Comparison (5M rows):

| metric | NDJSON | snapshot | improvement |
|---|---:|---:|---:|
| load time (`elapsed_ms`) | 21.9–26.8 s | 0.89–1.11 s | **~20–30x faster** |
| process wall to ready | 27.68 s | 1.56–1.63 s | **~17–18x faster** |
| peak RSS | 1253.9 MiB | 982.6–1037.6 MiB | **~15–22% lower** |

The NDJSON load time varies between runs on the same machine (21.9 s in the
save run vs 26.8 s in the load-only run), likely due to CPU/frequency or
background disk activity; both are reported rather than cherry-picking.

## Interpretation and remaining costs

- The target (binary load >= 5x faster than NDJSON load with lower peak RSS) is
  met at both 1M and 5M rows locally. The snapshot path skips NDJSON parsing,
  tag interning, per-row encoding, index insertion/re-hashing and chunk
  reallocation; it reads raw LE column bytes, pre-sizes shard maps, and copies
  stored cluster chunks directly.
- Snapshot load time is dominated by reading ~78 MB (1M) / ~389 MB (5M) from
  disk and converting raw column bytes into typed leaf chunks. Peak RSS during
  load is mostly the final in-memory table plus read buffers; no full file copy
  is held.
- Save time is proportional to in-memory data size (~0.58 s for 1M, ~3.26 s for
  5M) and streams through a 1 MiB buffer. Delta bitmap postings are
  materialized into base roaring bitmaps during save; a save taken while an
  older snapshot is pinned can transiently materialize those deltas.
- For reference on the remote `tencent-us` runner, earlier NDJSON 20M-row
  startup was ~96 s (see `docs/benchmarks-tencent-us.md`); the local 5M
  snapshot restore at ~1 s suggests a large cold-start reduction, but no
  tencent-us snapshot measurement has been recorded yet.
