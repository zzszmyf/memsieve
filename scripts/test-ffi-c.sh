#!/usr/bin/env bash
# Compiles and runs the C smoke test against the memsieve C ABI.
#
# Verifies:
#   1. the committed header is valid C11 (`cc -std=c11 -fsyntax-only`);
#   2. a C program links the static library and runs a query/batch/stats loop;
#   3. a C program links the shared library (dylib/so) and runs.
#
# Usage: scripts/test-ffi-c.sh [--release|--debug]   (default: --release)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PROFILE="release"
if [[ "${1:-}" == "--debug" ]]; then
  PROFILE="debug"
fi

CC="${CC:-cc}"
INCLUDE="$ROOT/crates/memsieve-ffi/include"
SRC="$ROOT/crates/memsieve-ffi/tests/c_smoke.c"

if [[ "$PROFILE" == "release" ]]; then
  cargo build -p memsieve-ffi --release
  BUILD_DIR="$ROOT/target/release"
else
  cargo build -p memsieve-ffi
  BUILD_DIR="$ROOT/target/debug"
fi

TMP="$(mktemp -d "${TMPDIR:-/tmp}/memsieve-ffi-c.XXXXXX")"
trap 'rm -rf "$TMP"' EXIT

echo "==> syntax check ($SRC)"
"$CC" -std=c11 -Wall -Wextra -Werror -I "$INCLUDE" -fsyntax-only "$SRC"

case "$(uname -s)" in
  Darwin) SHARED_EXT="dylib"; EXTRA_LIBS=() ;;
  Linux)  SHARED_EXT="so";    EXTRA_LIBS=(-lpthread -ldl -lm) ;;
  *) echo "unsupported platform $(uname -s)" >&2; exit 1 ;;
esac

STATIC_LIB="$BUILD_DIR/libmemsieve_ffi.a"
SHARED_LIB="$BUILD_DIR/libmemsieve_ffi.$SHARED_EXT"
[[ -f "$STATIC_LIB" ]] || { echo "missing $STATIC_LIB" >&2; exit 1; }
[[ -f "$SHARED_LIB" ]] || { echo "missing $SHARED_LIB" >&2; exit 1; }

echo "==> static link + run"
"$CC" -std=c11 -Wall -Wextra -Werror -I "$INCLUDE" "$SRC" "$STATIC_LIB" \
  ${EXTRA_LIBS[@]+"${EXTRA_LIBS[@]}"} -o "$TMP/c_smoke_static"
"$TMP/c_smoke_static" "$TMP/rows-static.ndjson"

echo "==> shared link + run"
"$CC" -std=c11 -Wall -Wextra -Werror -I "$INCLUDE" "$SRC" \
  -L "$BUILD_DIR" -lmemsieve_ffi ${EXTRA_LIBS[@]+"${EXTRA_LIBS[@]}"} -o "$TMP/c_smoke_shared"
if [[ "$(uname -s)" == "Darwin" ]]; then
  DYLD_LIBRARY_PATH="$BUILD_DIR${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
    "$TMP/c_smoke_shared" "$TMP/rows-shared.ndjson"
else
  LD_LIBRARY_PATH="$BUILD_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    "$TMP/c_smoke_shared" "$TMP/rows-shared.ndjson"
fi

echo "==> C ABI tests passed"
