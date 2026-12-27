# Multi-stage Linux build for `rocksdb-kv` with thread-local `io_uring`
# acceleration inside RocksDB MultiGet / iterator prefetching (no Folly).
#
# Build production server image:
#   docker build -t rocksdb-kv .
#
# Run server (pass seccomp=unconfined or an io_uring-permitting seccomp profile
# so the Linux kernel permits io_uring_setup; falls back cleanly if blocked):
#   docker run --rm --security-opt seccomp=unconfined \
#     -p 50051:50051 -p 8080:8080 -p 6379:6379 \
#     -v rocksdb-kv-data:/data \
#     rocksdb-kv
#
# Build & run Linux benchmark image (compares io_uring ON vs OFF, plus bench_handoff):
#   docker build --target bench -t rocksdb-kv-bench .
#   docker run --rm --security-opt seccomp=unconfined rocksdb-kv-bench \
#     /usr/local/bin/bench_kv_no_uring --protocol resp
#   docker run --rm --security-opt seccomp=unconfined rocksdb-kv-bench \
#     /usr/local/bin/bench_kv_uring --protocol resp
#   docker run --rm rocksdb-kv-bench /usr/local/bin/bench_handoff --workers 1 --callers 128

FROM rust:1-trixie AS builder

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    clang \
    libclang-dev \
    liburing-dev \
    pkg-config \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Cache dependency compilation separately from application source.
COPY Cargo.toml Cargo.lock* build.rs ./
COPY proto ./proto
RUN mkdir -p src \
    && echo "pub fn _dummy() {}" > src/lib.rs \
    && echo "fn main() {}" > src/main.rs \
    && cargo build --release --features io-uring-multiget \
    && rm -rf src

COPY src ./src
RUN touch src/lib.rs src/main.rs \
    && cargo build --release --features io-uring-multiget

# Optional benchmark stage (`docker build --target bench`) — skipped by default builds.
FROM builder AS bench

COPY examples ./examples
RUN cargo build --release --features io-uring-multiget --example bench_kv \
    && cp target/release/examples/bench_kv /usr/local/bin/bench_kv_uring \
    && cargo build --release --example bench_kv \
    && cp target/release/examples/bench_kv /usr/local/bin/bench_kv_no_uring \
    && cargo build --release --no-default-features --example bench_kv \
    && cp target/release/examples/bench_kv /usr/local/bin/bench_kv_no_coalesce \
    && cargo build --release --example bench_handoff \
    && cp target/release/examples/bench_handoff /usr/local/bin/bench_handoff

FROM debian:trixie-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    liburing2 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /data

COPY --from=builder /app/target/release/rocksdb-kv /usr/local/bin/rocksdb-kv

EXPOSE 50051 8080 6379

ENV KV_GRPC_ADDR=0.0.0.0:50051 \
    KV_HTTP_ADDR=0.0.0.0:8080 \
    KV_RESP_ADDR=0.0.0.0:6379 \
    KV_DATA_DIR=/data

VOLUME ["/data"]

ENTRYPOINT ["/usr/local/bin/rocksdb-kv"]
