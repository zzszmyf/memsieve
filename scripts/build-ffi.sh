#!/usr/bin/env bash
# Builds memsieve-ffi in release mode and stages the C header plus static and
# shared libraries under dist/:
#   dist/include/memsieve.h
#   dist/lib/libmemsieve_ffi.a
#   dist/lib/libmemsieve_ffi.{so,dylib}   (depending on target / host)
#
# Usage:
#   scripts/build-ffi.sh                      # build for the host
#   scripts/build-ffi.sh <target-triple>      # cross-compile (see below)
#   TARGET=<target-triple> scripts/build-ffi.sh
#
# Cross-compiling x86_64-unknown-linux-gnu from macOS:
#   Requires cargo-zigbuild and zig:
#     brew install zig
#     cargo install cargo-zigbuild --locked
#     rustup target add x86_64-unknown-linux-gnu
#   Then run: scripts/build-ffi.sh x86_64-unknown-linux-gnu
#
#   Docker fallback if zig/cargo-zigbuild is unavailable:
#     docker run --rm -v "$PWD":/work -w /work rust:1-bookworm \
#       bash -c 'cargo build -p memsieve-ffi --release && cp target/release/libmemsieve_ffi.{a,so} dist/lib/'
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

TARGET="${1:-${TARGET:-}}"
HEADER_SRC="$ROOT/crates/memsieve-ffi/include/memsieve.h"
DIST_INCLUDE="$ROOT/dist/include"
DIST_LIB="$ROOT/dist/lib"

host_triple() {
  rustc -vV | sed -n 's/^host: //p'
}

HOST="$(host_triple)"
if [[ -z "$TARGET" ]]; then
  TARGET="$HOST"
fi

# Build the crate for the requested target.
if [[ "$TARGET" == "$HOST" ]]; then
  echo "==> cargo build -p memsieve-ffi --release (host $TARGET)"
  cargo build -p memsieve-ffi --release
  BUILD_DIR="$ROOT/target/release"
else
  echo "==> cross-compiling memsieve-ffi for $TARGET (host $HOST)"
  target_installed() {
    rustup target list --installed 2>/dev/null | grep -qx "$TARGET"
  }

  if command -v zig >/dev/null 2>&1 && (command -v cargo-zigbuild >/dev/null 2>&1 || cargo zigbuild --version >/dev/null 2>&1); then
    if ! target_installed; then
      echo "error: Rust target $TARGET is not installed." >&2
      echo "Install it with: rustup target add $TARGET" >&2
      exit 1
    fi
    echo "==> cargo zigbuild -p memsieve-ffi --release --target $TARGET"
    cargo zigbuild -p memsieve-ffi --release --target "$TARGET"
  elif [[ "$HOST" == *-apple-darwin && "$TARGET" == *-apple-darwin ]]; then
    if ! target_installed; then
      echo "error: Rust target $TARGET is not installed." >&2
      echo "Install it with: rustup target add $TARGET" >&2
      exit 1
    fi
    echo "==> cargo build -p memsieve-ffi --release --target $TARGET"
    cargo build -p memsieve-ffi --release --target "$TARGET"
  elif [[ "$TARGET" == x86_64-unknown-linux-gnu && "$HOST" == *-apple-darwin ]]; then
    {
      echo "error: cannot cross-compile $TARGET from $HOST without zig + cargo-zigbuild."
      echo
      echo "Option 1 - install zig + cargo-zigbuild:"
      echo "  brew install zig"
      echo "  cargo install cargo-zigbuild --locked"
      echo "  rustup target add x86_64-unknown-linux-gnu"
      echo "  scripts/build-ffi.sh $TARGET"
      echo
      echo "Option 2 - build inside Docker:"
      echo "  docker run --rm -v \"\$PWD\":/work -w /work rust:1-bookworm \\"
      echo "    cargo build -p memsieve-ffi --release"
      echo "  (then copy target/release/libmemsieve_ffi.{a,so} into dist/lib/)"
    } >&2
    exit 1
  else
    echo "error: no cross linker configured for $TARGET from $HOST." >&2
    echo "Install cargo-zigbuild + zig, or pass a target matching the host." >&2
    exit 1
  fi
  BUILD_DIR="$ROOT/target/$TARGET/release"
fi

# Determine the shared library extension for the target.
case "$TARGET" in
  *linux*) SHARED_EXT="so" ;;
  *darwin*|*apple*) SHARED_EXT="dylib" ;;
  *windows*) SHARED_EXT="dll" ;;
  *)
    echo "error: unsupported target $TARGET (cannot determine shared library extension)." >&2
    exit 1
    ;;
esac

STATIC_LIB="$BUILD_DIR/libmemsieve_ffi.a"
SHARED_LIB="$BUILD_DIR/libmemsieve_ffi.$SHARED_EXT"

if [[ ! -f "$STATIC_LIB" ]]; then
  echo "error: expected static library not found: $STATIC_LIB" >&2
  exit 1
fi
if [[ ! -f "$SHARED_LIB" ]]; then
  echo "error: expected shared library not found: $SHARED_LIB" >&2
  exit 1
fi

if [[ ! -f "$HEADER_SRC" ]]; then
  echo "==> header missing, generating it"
  "$ROOT/scripts/gen-header.sh"
fi

mkdir -p "$DIST_INCLUDE" "$DIST_LIB"
rm -f "$DIST_LIB"/libmemsieve_ffi.a "$DIST_LIB"/libmemsieve_ffi.so \
      "$DIST_LIB"/libmemsieve_ffi.dylib "$DIST_LIB"/libmemsieve_ffi.dll
cp "$HEADER_SRC" "$DIST_INCLUDE/memsieve.h"

# Stamp the staged header with the static library hash. cgo tracks included
# headers, so a changed Rust library invalidates the Go build cache and forces
# dependent Go binaries (memsieve-server / loadgen / tests) to relink. Without
# this, plain `go build` keeps a cached binary linked against the old archive.
if command -v sha256sum >/dev/null 2>&1; then
  LIB_SHA="$(sha256sum "$STATIC_LIB" | awk '{print $1}')"
elif command -v shasum >/dev/null 2>&1; then
  LIB_SHA="$(shasum -a 256 "$STATIC_LIB" | awk '{print $1}')"
else
  LIB_SHA="$(openssl dgst -sha256 "$STATIC_LIB" | awk '{print $NF}')"
fi
printf '\n/* memsieve static library sha256: %s */\n' "$LIB_SHA" >> "$DIST_INCLUDE/memsieve.h"
cp "$STATIC_LIB" "$DIST_LIB/libmemsieve_ffi.a"
cp "$SHARED_LIB" "$DIST_LIB/libmemsieve_ffi.$SHARED_EXT"

echo "==> staged artifacts for $TARGET:"
ls -l "$DIST_INCLUDE/memsieve.h" "$DIST_LIB/libmemsieve_ffi.a" "$DIST_LIB/libmemsieve_ffi.$SHARED_EXT"

# Optional extra staging locations (used by custom Go cgo setups).
if [[ -n "${MS_LIB_DIR:-}" ]]; then
  mkdir -p "$MS_LIB_DIR"
  cp "$STATIC_LIB" "$MS_LIB_DIR/libmemsieve_ffi.a"
  cp "$SHARED_LIB" "$MS_LIB_DIR/libmemsieve_ffi.$SHARED_EXT"
  echo "==> also staged libraries in $MS_LIB_DIR"
fi
if [[ -n "${MS_INCLUDE_DIR:-}" ]]; then
  mkdir -p "$MS_INCLUDE_DIR"
  cp "$HEADER_SRC" "$MS_INCLUDE_DIR/memsieve.h"
  echo "==> also staged header in $MS_INCLUDE_DIR"
fi
