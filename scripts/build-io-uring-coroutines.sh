#!/usr/bin/env bash
# Native Linux build/test helper for `rocksdb-kv` with `--features io-uring-coroutines`
# (RocksDB C++20 coroutines + Folly IoUringBackend + liburing >= 2.15).
#
# Tested on Debian 13 (trixie) and Ubuntu 25.10 / 26.04 (auto-selects gcc-14 when
# the default gcc is >= 15, since Folly's pinned libunwind fails under -std=gnu23).
#
# Prerequisites (Debian/Ubuntu):
#   sudo apt-get update && sudo apt-get install -y \
#     build-essential cmake ninja-build python3 python3-pip pkg-config patchelf \
#     git curl wget libssl-dev liburing-dev zlib1g-dev libbz2-dev \
#     autoconf automake libtool clang libclang-dev llvm protobuf-compiler
#   # On Ubuntu 25.10 / 26.04 (default gcc >= 15), also install gcc-14:
#   sudo apt-get install -y gcc-14 g++-14
#
# Usage:
#   ./scripts/build-io-uring-coroutines.sh                                           # build server
#   ./scripts/build-io-uring-coroutines.sh build --release --features io-uring-coroutines --example bench_kv
#   ./scripts/build-io-uring-coroutines.sh test --release --features io-uring-coroutines
#
# Environment variables:
#   ROCKSDB_FOLLY_SCRATCH_DIR  Where Folly + liburing 2.15 are built/cached
#                              (default: <repo>/.folly-build, e.g. /mnt/raid/folly-build)
#   RUST_ROCKSDB_REF           rust-rocksdb tag for build_folly.sh (default: v0.55.0)
#   REBUILD_FOLLY=1            Force rebuilding Folly even if installed/ exists

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
SCRATCH_DIR="${ROCKSDB_FOLLY_SCRATCH_DIR:-$REPO_DIR/.folly-build}"
RUST_ROCKSDB_REF="${RUST_ROCKSDB_REF:-v0.55.0}"
RUST_ROCKSDB_DIR="${RUST_ROCKSDB_DIR:-$SCRATCH_DIR/rust-rocksdb}"

if [ "$(uname -s)" != "Linux" ]; then
  echo "error: --features io-uring-coroutines is Linux-only" >&2
  exit 1
fi

# Auto-select gcc-14/g++-14 if default gcc is >= 15 (Folly's pinned libunwind uses K&R C).
if [ -z "${CC:-}" ] && command -v gcc >/dev/null 2>&1; then
  GCC_MAJOR="$(gcc -dumpversion | cut -d. -f1)"
  if [ "${GCC_MAJOR:-0}" -ge 15 ]; then
    if command -v gcc-14 >/dev/null 2>&1 && command -v g++-14 >/dev/null 2>&1; then
      export CC=gcc-14
      export CXX=g++-14
      echo ">>> Default gcc is ${GCC_MAJOR}; using CC=gcc-14 CXX=g++-14 for Folly/libunwind compatibility"
    else
      echo "error: default gcc is ${GCC_MAJOR} (C23 breaks Folly's pinned libunwind) and gcc-14/g++-14 not found." >&2
      echo "       Install gcc-14 g++-14 or set CC/CXX explicitly." >&2
      exit 1
    fi
  fi
fi

# Step 1: Build Folly + liburing >= 2.15 once and cache under $SCRATCH_DIR.
if [ "${REBUILD_FOLLY:-0}" = "1" ] || [ ! -d "$SCRATCH_DIR/installed" ]; then
  echo ">>> Building Folly + liburing >= 2.15 into $SCRATCH_DIR (takes ~15-30 min once)..."
  mkdir -p "$SCRATCH_DIR"
  if [ ! -d "$RUST_ROCKSDB_DIR/.git" ]; then
    git clone --depth 1 --branch "$RUST_ROCKSDB_REF" \
      https://github.com/zaidoon1/rust-rocksdb.git "$RUST_ROCKSDB_DIR"
  fi
  (
    cd "$RUST_ROCKSDB_DIR"
    git submodule update --init --recursive --depth 1 || git submodule update --init --recursive
    ROCKSDB_FOLLY_SCRATCH_DIR="$SCRATCH_DIR" ./scripts/build_folly.sh
  )
else
  echo ">>> Reusing cached Folly install at $SCRATCH_DIR/installed"
fi

# Step 2: Export Folly + liburing >= 2.15 paths and ELF weak-symbol flag.
export ROCKSDB_FOLLY_INSTALL_PATH="$SCRATCH_DIR/installed"
export CXXFLAGS="${CXXFLAGS:+$CXXFLAGS }-DFOLLY_HAVE_WEAK_SYMBOLS=1"

if [ -f "$SCRATCH_DIR/liburing-prefix.txt" ]; then
  LIBURING_PREFIX="$(cat "$SCRATCH_DIR/liburing-prefix.txt")"
  export PKG_CONFIG_PATH="$LIBURING_PREFIX/lib/pkgconfig:${PKG_CONFIG_PATH:-}"
  export CPATH="$LIBURING_PREFIX/include:${CPATH:-}"
  export LIBRARY_PATH="$LIBURING_PREFIX/lib:${LIBRARY_PATH:-}"
  export LD_LIBRARY_PATH="$LIBURING_PREFIX/lib:${LD_LIBRARY_PATH:-}"
  export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-C link-arg=-Wl,-rpath,$LIBURING_PREFIX/lib"
fi

# Step 3: Run cargo (default: build release server with --features io-uring-coroutines).
cd "$REPO_DIR"
if [ "$#" -eq 0 ]; then
  set -- build --release --features io-uring-coroutines
fi

echo ">>> Running: cargo $*"
exec cargo "$@"
