# rocksdb-kv

Standalone, multi-protocol binary KV server wrapping RocksDB (`tonic` gRPC + `axum` HTTP/1.1 + raw-TCP Redis RESP2) with dedicated `flume` worker pools, opportunistic `Get -> MultiGet` coalescing, and optional Linux `io_uring` reads (thread-local `MultiGet` or Folly C++20 coroutines).
It stores raw byte keys and values in the default column family, without schema definitions or `serde`.

## Architecture

- **Protocol frontends** (all share one `KvStore`, each independently disableable via `off`):
  - **gRPC (`src/grpc.rs`, `proto/kv.proto`, default `:50051`)**: `kv.v1.Kv` service (`Get`, `MultiGet`, `Put`, `Delete`, `WriteBatch`, streaming `Scan`, plus admin `Flush` and `Compact`) with per-request `ReadOpts` / `WriteOpts` overrides over server defaults. All keys and values decode directly into `bytes::Bytes`.
  - **HTTP/1.1 (`src/http.rs`, default `:8080`)**: Data-plane Axum routes (`GET /health` returning `application/json` runtime status; `GET|PUT|DELETE /kv/{key}` using raw `application/octet-stream` payloads, 32 MiB body limit).
  - **RESP2 (`src/resp.rs`, default `:6379`)**: Zero-copy pipelined TCP Redis protocol (`PING`, `GET`, `MGET`, `SET`, `MSET`, `DEL`, plus `FLUSHMEMTABLE` and `COMPACT` for Kvrocks parity).
- **Worker pools & async read path (`src/store.rs`, `src/async_read.rs`, `cpp/rocksdb_async_bridge.cc`)**: Dedicated OS thread pools backed by `flume::bounded` (applying async backpressure via `send_async` instead of `tokio::sync::Semaphore` or `spawn_blocking`):
  - **Reads (`read_workers`)**: By default, serves `Get` and `MultiGet` on dedicated `flume` threads. With `coalesce-multiget` (enabled by default), concurrent `Get` requests already waiting in the queue with matching `ReadOpts` are opportunistically drained (zero artificial wait) into a single `DB::batched_multi_get_pinned_batch_opt` call. With `--features io-uring-coroutines`, the `flume` read pool is omitted and reads dispatch directly via the C++ bridge onto RocksDB's `RocksDBAsyncRead` `folly::IoUringBackend` coroutine executor.
  - **Writes (`write_workers`)**: Serves `Put`, `Delete`, and atomic `WriteBatch` (including `DeleteRange`), keeping Tokio workers non-blocking while letting concurrent `sync=true` writers leverage RocksDB's internal group commit.
  - **Scans (`scan_workers`)**: Streams 64 KiB / 256-item chunks from a `DBRawIterator` (`keys_only` skips value copies) over a bounded `flume` channel; dropping the client stream immediately stops iteration and releases the iterator.

## Cargo Features

| Feature | Default | Description |
| --- | --- | --- |
| `coalesce-multiget` | Yes | Opportunistically coalesce queued single-key `Get`s into one RocksDB batched `MultiGet`. |
| `io-uring-multiget` | No (Linux) | Enables RocksDB's thread-local `liburing` rings inside `MultiGet` (no Folly / C++20 coroutines; per-SST parallel). |
| `io-uring-coroutines` | No (Linux) | Enables `liburing` + Folly C++20 coroutines (`DB::GetAsync` / `DB::MultiGetAsync` on `RocksDBAsyncRead` `IoUringBackend`; cross-SST parallel, skips the `flume` read pool; requires `ROCKSDB_FOLLY_INSTALL_PATH`). |

## Running the Server

```bash
# macOS / Linux (without io_uring)
cargo run --release

# Linux with thread-local io_uring inside MultiGet (requires liburing-dev)
cargo run --release --features io-uring-multiget

# Linux with cross-SST Folly C++20 coroutines (builds & caches Folly + liburing 2.15 automatically;
# set ROCKSDB_FOLLY_SCRATCH_DIR=/mnt/raid/folly-build to reuse an existing cache)
./scripts/build-io-uring-coroutines.sh
./scripts/build-io-uring-coroutines.sh build --release --features io-uring-coroutines --example bench_kv
./scripts/build-io-uring-coroutines.sh test --release --features io-uring-coroutines

# Inspect all CLI flags and environment variables
cargo run --release -- --help
```

### Configuration (CLI Flags & Environment Variables)

All options can be passed either as CLI flags (`--flag value` or `--flag=true|false`) or environment variables:

| CLI Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `--grpc-addr` | `KV_GRPC_ADDR` | `0.0.0.0:50051` | gRPC listen address (`off` to disable) |
| `--http-addr` | `KV_HTTP_ADDR` | `0.0.0.0:8080` | HTTP/1.1 listen address (`off` to disable) |
| `--resp-addr` | `KV_RESP_ADDR` | `0.0.0.0:6379` | RESP2 TCP listen address (`off` to disable) |
| `--data-dir` | `KV_DATA_DIR` | `./data` | RocksDB data directory |
| `--read-workers` | `KV_READ_WORKERS` | `8` | Dedicated read worker threads (or Folly `IoUringBackend` read executor threads under `--features io-uring-coroutines`) |
| `--write-workers` | `KV_WRITE_WORKERS` | `4` | Dedicated write worker threads |
| `--scan-workers` | `KV_SCAN_WORKERS` | `4` | Dedicated scan worker threads |
| `--queue-capacity` | `KV_QUEUE_CAPACITY` | `4096` | Bounded `flume` queue depth per pool |
| `--max-coalesce-batch` | `KV_MAX_COALESCE_BATCH` | `32` | Max single-key `Get`s coalesced per `MultiGet` |
| `--block-cache-mb` | `KV_BLOCK_CACHE_MB` | `256` | RocksDB LRU block cache size (MiB) |
| `--direct-reads` | `KV_DIRECT_READS` | `true` | Bypass OS page cache (`O_DIRECT` / `F_NOCACHE`) for SST user reads |
| `--direct-flush-compaction` | `KV_DIRECT_FLUSH_COMPACTION` | `true` | Bypass OS page cache for flushes and compactions |
| `--fill-cache` | `KV_FILL_CACHE` | `true` | Default `ReadOptions::fill_cache` (overridable per gRPC request) |
| `--verify-checksums` | `KV_VERIFY_CHECKSUMS` | `true` | Default `ReadOptions::verify_checksums` (overridable per gRPC request) |
| `--sync-writes` | `KV_SYNC_WRITES` | `false` | Default `WriteOptions::sync` (`false` = async WAL; overridable per gRPC request) |
| `--disable-wal` | `KV_DISABLE_WAL` | `false` | Default `WriteOptions::disable_wal` (overridable per gRPC request) |

### Docker

Pre-built multi-arch (`linux/amd64`, `linux/arm64`) images compiled with `--features io-uring-coroutines` are published to GHCR on every `vX.Y.Z` release tag:

```bash
# Run pre-built image from GHCR (seccomp=unconfined or an io_uring-permitting seccomp
# profile enables io_uring_setup; falls back cleanly to sync reads if blocked)
docker run --rm --security-opt seccomp=unconfined \
  -p 50051:50051 -p 8080:8080 -p 6379:6379 \
  -v rocksdb-kv-data:/data \
  ghcr.io/tnhcdata/rocksdb-uring:latest

# Build locally with Folly C++20 coroutines + liburing >= 2.15 (--features io-uring-coroutines)
docker build -f Dockerfile.io-uring-coroutines -t rocksdb-kv-coroutines .

# Or build locally with thread-local io_uring MultiGet only (--features io-uring-multiget, ~121 MB)
docker build -t rocksdb-kv .
```

## Benchmarking (`examples/bench_kv` & `examples/bench_handoff.rs`)

- **`examples/bench_kv`**: Unified end-to-end benchmark supporting all three protocols (`--protocol grpc`, `--protocol http`, `--protocol resp`), either in-process (default, seeds & compacts a fresh local RocksDB) or against an external running server (`--target HOST:PORT`, e.g. a standalone `rocksdb-kv` instance or Apache Kvrocks).
- **`examples/bench_handoff.rs`**: Controlled async→sync handoff microbenchmark (no RocksDB/gRPC) comparing `spawn_blocking (512)`, `spawn_blocking (cap)`, `sem+spawn_blk (cap)`, and `flume (dedicated)` — see [`docs/async-sync-handoff.md`](docs/async-sync-handoff.md) for recorded results.

### Running Locally (macOS or native Linux)

```bash
# In-process RESP2 benchmark (default protocol; coalesce-multiget ON, io-uring-multiget OFF)
cargo run --release --example bench_kv

# In-process Axum HTTP/1.1 or gRPC benchmark
cargo run --release --example bench_kv -- --protocol http
cargo run --release --example bench_kv -- --protocol grpc

# Without Get->MultiGet coalescing / Linux with io-uring-multiget ON
cargo run --release --no-default-features --example bench_kv
cargo run --release --features io-uring-multiget --example bench_kv

# External host:port benchmarks (against a running rocksdb-kv or Kvrocks)
cargo run --release --example bench_kv -- --protocol grpc --target 127.0.0.1:50051 --compact
cargo run --release --example bench_kv -- --protocol http --target 127.0.0.1:8080 --compact --admin-grpc 127.0.0.1:50051
cargo run --release --example bench_kv -- --protocol resp --target 127.0.0.1:6379 --compact
cargo run --release --example bench_kv -- --protocol resp --target 127.0.0.1:6666 --compact

# Async -> sync handoff microbenchmark
cargo run --release --example bench_handoff
```

### Running on Linux via Docker (`io_uring` ON vs OFF)

The `Dockerfile` includes an optional `bench` target (skipped by normal `docker build`) that pre-builds `bench_kv` in three feature combinations:

```bash
docker build --target bench -t rocksdb-kv-bench .

# 1. Baseline: coalesce OFF, io_uring OFF
docker run --rm --security-opt seccomp=unconfined rocksdb-kv-bench \
  /usr/local/bin/bench_kv_no_coalesce

# 2. coalesce ON, io_uring OFF
docker run --rm --security-opt seccomp=unconfined rocksdb-kv-bench \
  /usr/local/bin/bench_kv_no_uring

# 3. coalesce ON, io_uring ON
docker run --rm --security-opt seccomp=unconfined rocksdb-kv-bench \
  /usr/local/bin/bench_kv_uring
```

Pass `--direct-reads false --direct-flush-compaction false` to compare Linux page-cache-backed reads instead of `O_DIRECT`, or `--protocol http` / `--protocol grpc` to benchmark HTTP/1.1 or gRPC. For the Folly coroutine build (`--features io-uring-coroutines`), use `docker build -f Dockerfile.io-uring-coroutines --target bench -t rocksdb-kv-coroutines-bench .` to build `/usr/local/bin/bench_kv_coroutines` and `/app/run_verify.sh`.

---

## Recorded Benchmark Results

All KV benchmarks were recorded on bare-metal Linux NVMe (**AWS EC2 `i9ge.3xlarge`**, 12-core ARM Neoverse-V3, 92 GiB RAM, Ubuntu 26.04.1 LTS / Linux 7.0, `6.8 TiB` Nitro SSD with `800k` sustained Read IOPS spec) using `4,096 B` incompressible values, `read_workers=16`, `write_workers=4`, `scan_workers=4`, `max_coalesce=32`, `block_cache=256 MiB`, `cache_index_and_filter_blocks=false`, and `concurrency=512`.

| Document | Scope | Headline Result |
| --- | --- | --- |
| [`docs/bench-direct-io.md`](docs/bench-direct-io.md) | Direct I/O (`O_DIRECT`) on `3` SSTs (`50k` keys), `fio` baseline, worker/batch scaling, metadata pitfall | `io-uring-multiget` + coalescing lifts cold `GET` **2.85×** (`500k`) & `MGET x32` **3.71×** (`666k`); scales to **748k keys/s** (93% of `fio`) |
| [`docs/bench-direct-io-spread.md`](docs/bench-direct-io-spread.md) | Direct I/O across `8`–`500` SSTs (`1M` keys / `4 GiB`), per-SST `io-uring-multiget` vs. Folly `io-uring-coroutines` + architecture diagrams | Per-SST `io-uring-multiget` drops to `+2.4%` at `500` SSTs; `io-uring-coroutines` holds **501k–508k** `GET` & **805k–876k** `MGET x32` (100% sustained NVMe) |
| [`docs/bench-os-cache.md`](docs/bench-os-cache.md) | Linux kernel page cache enabled (`direct=false`) on the same `50k`-key dataset | `pread` serves from RAM (`2.41M–2.43M keys/s`, no `io_uring` gain); warm block cache still leads at **3.42M–3.48M keys/s** |
| [`docs/bench-protocols-warm.md`](docs/bench-protocols-warm.md) | Warm block cache & async-WAL writes across RESP2, Axum HTTP/1.1, and gRPC (`conc=512` & `256`) | Warm `Get`: **736k** RESP2 vs. **603k** HTTP/1.1 vs. **245k** gRPC; warm `MultiGet x32`: **3.40M** RESP2 vs. **2.02M** gRPC |
| [`docs/async-sync-handoff.md`](docs/async-sync-handoff.md) | Pure Tokio async → sync handoff microbenchmark (`examples/bench_handoff.rs`, Apple M4) | Dedicated `flume` pool reaches **3.48M ops/s** (pure) / **903k ops/s** (`2 µs` work) vs. **148k–194k** on default `spawn_blocking` |

### 1. Direct I/O — No OS Page Cache (`3` SSTs, Primary Baseline)

Full RESP2 tables, `fio` baseline, scaling sweeps, metadata pitfall note, and reproduction commands: **[`docs/bench-direct-io.md`](docs/bench-direct-io.md)**.

With `O_DIRECT` enabled, cold reads hit NVMe directly instead of the Linux page cache. Without `io_uring`, both single-key `GET` and batched `MGET` stall at the synchronous `pread` ceiling of the worker pool. Combining `coalesce-multiget` with thread-local `io_uring` lets each worker issue batched async disk reads, lifting cold throughput by roughly 3×–4× and scaling close to the drive's raw `fio` IOPS limit without adding measurable overhead to warm block-cache reads.

### 2. Direct I/O Across Many Small SSTs — Per-SST `io-uring-multiget` vs. Cross-SST `io-uring-coroutines`

Full many-SST matrix, SST-count and thread sweeps, and read-path / lifetime diagrams: **[`docs/bench-direct-io-spread.md`](docs/bench-direct-io-spread.md)**.

RocksDB's synchronous `MultiGet` submits `io_uring` reads one SST file at a time, so when random lookups fan out across dozens or hundreds of SSTs, per-SST `--features io-uring-multiget` loses almost all of its benefit. Switching to `--features io-uring-coroutines` (Folly C++20 coroutines over `DB::GetAsync` / `DB::MultiGetAsync`) restores full cross-SST parallelism and saturates the NVMe drive regardless of SST count. The main trade-off is modest FFI and request-allocation overhead on warm block-cache hits compared to the `flume` read pool.

### 3. OS Page Cache Enabled (Reference Comparison)

Full RESP2 tables and reproduction commands: **[`docs/bench-os-cache.md`](docs/bench-os-cache.md)**.

Disabling `O_DIRECT` lets the Linux page cache serve a dataset that fits in RAM even when RocksDB's block cache is bypassed, which masks storage bottlenecks that show up once data exceeds memory. Because buffered `pread` is already serving from kernel RAM in this setup, `io_uring` provides no speedup. Serving from RocksDB's warm block cache still outperforms the OS page cache by avoiding kernel copies and repeated block checksum verification.

### 4. Multi-Protocol Comparison (Warm Block Cache, Direct I/O)

Full protocol comparison tables: **[`docs/bench-protocols-warm.md`](docs/bench-protocols-warm.md)**.

On warm block-cache point reads, framing and transport overhead dominate: raw pipelined RESP2 leads, Axum HTTP/1.1 sits close behind, and `tonic` gRPC trails due to HTTP/2 and protobuf framing. Batching with `MultiGet` amortizes that overhead and narrows the gap considerably. Async-WAL writes converge more closely across all three protocols as RocksDB write-path overhead takes over.

### 5. Async → Sync Handoff (Why Dedicated Worker Pools?)

Full paced RPS sweeps, closed-loop tables, and root-cause analysis: **[`docs/async-sync-handoff.md`](docs/async-sync-handoff.md)**.

To isolate the Tokio async-to-sync boundary from RocksDB and networking, [`examples/bench_handoff.rs`](examples/bench_handoff.rs) benchmarks four offload strategies. Tokio's default `spawn_blocking` pool oversubscribes under bursty load and collapses from mutex and scheduler contention; capping `max_blocking_threads(N)` fixes that for simple single-op workloads, though it remains runtime-global, unbounded, and opaque to sibling queued requests. Gating `spawn_blocking` with `tokio::sync::Semaphore(N)` also breaks down at high QPS because releasing permits inside the blocking closure forces a cross-thread wake-and-schedule round-trip between consecutive ops. Dedicated OS worker pools over `flume::bounded` deliver the highest throughput and flattest tail latency while giving `rocksdb-kv` isolated read/write/scan queues, bounded async backpressure, persistent thread-local `io_uring` rings, and zero-wait `Get -> MultiGet` coalescing.
