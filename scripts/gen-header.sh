#!/usr/bin/env bash
# Regenerates the committed C header for memsieve-ffi from the Rust source.
#
# Usage: scripts/gen-header.sh [--check]
#   --check  verify the committed header is up to date without modifying it
#
# Requires cbindgen (https://github.com/mozilla/cbindgen):
#   cargo install cbindgen --locked --version 0.29.4
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CRATE_DIR="$ROOT/crates/memsieve-ffi"
CONFIG="$CRATE_DIR/cbindgen.toml"
HEADER="$CRATE_DIR/include/memsieve.h"

find_cbindgen() {
  if [[ -n "${CBINDGEN:-}" && -x "${CBINDGEN}" ]]; then
    echo "$CBINDGEN"
  elif command -v cbindgen >/dev/null 2>&1; then
    command -v cbindgen
  elif [[ -x "$HOME/.cargo/bin/cbindgen" ]]; then
    echo "$HOME/.cargo/bin/cbindgen"
  else
    return 1
  fi
}

if ! CBINDGEN_BIN="$(find_cbindgen)"; then
  echo "error: cbindgen not found." >&2
  echo "Install it with: cargo install cbindgen --locked --version 0.29.4" >&2
  echo "or set CBINDGEN=/path/to/cbindgen." >&2
  exit 1
fi

CHECK=0
if [[ "${1:-}" == "--check" ]]; then
  CHECK=1
fi

mkdir -p "$(dirname "$HEADER")"

if [[ "$CHECK" -eq 0 ]]; then
  "$CBINDGEN_BIN" "$CRATE_DIR" --config "$CONFIG" --output "$HEADER" --quiet
  echo "generated $HEADER"
  exit 0
fi

TMP="$(mktemp "${TMPDIR:-/tmp}/memsieve.h.XXXXXX")"
trap 'rm -f "$TMP"' EXIT
"$CBINDGEN_BIN" "$CRATE_DIR" --config "$CONFIG" --output "$TMP" --quiet
if ! diff -u "$HEADER" "$TMP"; then
  echo "error: $HEADER is out of date; run 'make header' and commit the result." >&2
  exit 1
fi
echo "header is up to date: $HEADER"
