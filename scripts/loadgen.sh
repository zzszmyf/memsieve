#!/usr/bin/env bash
# Build and run memsieve-server on a deterministic dataset, then drive it with
# memsieve-loadgen. Extra arguments are passed to memsieve-loadgen; with no
# arguments it runs concurrency levels 1, 4 and 16.
#
# Environment:
#   MEMSIERVE_LOADGEN_ITEMS     items rows (default 1000000)
#   MEMSIERVE_LOADGEN_CAMPAIGNS campaigns rows (default 10000)
#   MEMSIERVE_LOADGEN_DATA_DIR  dataset dir (default target/loadgen-data)
#   MEMSIERVE_LOADGEN_PORT      server port (default 18080)
#   MEMSIERVE_LOADGEN_REGEN=1   regenerate the dataset even if present
#   MEMSIERVE_LOADGEN_SKIP_BUILD=1 skip cargo/go builds
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

ITEMS="${MEMSIERVE_LOADGEN_ITEMS:-1000000}"
CAMPAIGNS="${MEMSIERVE_LOADGEN_CAMPAIGNS:-10000}"
DATA_DIR="${MEMSIERVE_LOADGEN_DATA_DIR:-$ROOT/target/loadgen-data}"
PORT="${MEMSIERVE_LOADGEN_PORT:-18080}"
SERVER_BIN="$ROOT/go/bin/memsieve-server"
LOADGEN_BIN="$ROOT/go/bin/memsieve-loadgen"
SCHEMA_FILE="$DATA_DIR/schema.json"
QUERY_FILE="$DATA_DIR/loadgen-query.json"
SERVER_LOG="$(mktemp "${TMPDIR:-/tmp}/memsieve-loadgen-server.XXXXXX.log")"
SERVER_PID=""

cleanup() {
  if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  if [ "${MEMSIERVE_LOADGEN_KEEP_LOG:-0}" != "1" ]; then
    rm -f "$SERVER_LOG"
  else
    echo "server log: $SERVER_LOG" >&2
  fi
}
trap cleanup EXIT

if [ "${MEMSIERVE_LOADGEN_SKIP_BUILD:-0}" != "1" ]; then
  ./scripts/build-ffi.sh >/dev/null
  mkdir -p "$ROOT/go/bin"
  (cd "$ROOT/go" && go build -o bin/memsieve-server ./cmd/memsieve-server && go build -o bin/memsieve-loadgen ./cmd/memsieve-loadgen)
fi

mkdir -p "$DATA_DIR"
cat > "$SCHEMA_FILE" <<'JSON'
[
  {
    "name": "items",
    "columns": [
      {"name": "id", "type": "u64"},
      {"name": "campaign_id", "type": "u32"},
      {"name": "status", "type": "u32"},
      {"name": "region", "type": "u32"},
      {"name": "bid", "type": "u64"},
      {"name": "tag", "type": "tag32"},
      {"name": "score", "type": "f64"}
    ],
    "primary_key": ["id"],
    "cluster_keys": [
      {"hash_columns": ["campaign_id"], "cluster_columns": ["bid"], "reversed": false}
    ],
    "bitmap_columns": ["status", "region", "tag"]
  },
  {
    "name": "campaigns",
    "columns": [
      {"name": "id", "type": "u32"},
      {"name": "active", "type": "bool"},
      {"name": "budget", "type": "u64"},
      {"name": "name", "type": "tag32"}
    ],
    "primary_key": ["id"],
    "bitmap_columns": ["active"]
  }
]
JSON

cat > "$QUERY_FILE" <<'JSON'
{"table":"items","filters":[{"col":"status","op":"eq","value":1},{"col":"region","op":"in","value":[1,7,9]}],"limit":100}
JSON

if [ "${MEMSIERVE_LOADGEN_REGEN:-0}" = "1" ] || [ ! -f "$DATA_DIR/items.ndjson" ] || [ ! -f "$DATA_DIR/campaigns.ndjson" ]; then
  echo "generating dataset: $ITEMS items, $CAMPAIGNS campaigns -> $DATA_DIR" >&2
  cargo run --release --quiet --example memsieve-gen -- \
    --seed 42 --items "$ITEMS" --campaigns "$CAMPAIGNS" --out "$DATA_DIR" >&2
fi

echo "starting memsieve-server on 127.0.0.1:$PORT" >&2
"$SERVER_BIN" --addr "127.0.0.1:$PORT" --schema-file "$SCHEMA_FILE" --data-dir "$DATA_DIR" \
  --log-level warn >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

READY=0
for _ in $(seq 1 600); do
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "memsieve-server exited early; log:" >&2
    cat "$SERVER_LOG" >&2
    exit 1
  fi
  if curl -sf "http://127.0.0.1:$PORT/healthz" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.1
done
if [ "$READY" != "1" ]; then
  echo "memsieve-server did not become ready; log:" >&2
  cat "$SERVER_LOG" >&2
  exit 1
fi

URL="http://127.0.0.1:$PORT/v1/query"

# Add the server URL unless the caller passed -url (or -url=...) themselves.
has_url=0
for arg in "$@"; do
  case "$arg" in
    -url|-url=*) has_url=1 ;;
  esac
done

if [ "$#" -eq 0 ]; then
  for c in 1 4 16; do
    "$LOADGEN_BIN" -url "$URL" -query-file "$QUERY_FILE" -c "$c" -n 2000 -warmup 100
  done
elif [ "$has_url" = "1" ]; then
  "$LOADGEN_BIN" "$@"
else
  "$LOADGEN_BIN" -url "$URL" "$@"
fi
