# RocksDB Benchmarks: Direct I/O — No OS Page Cache (`--direct-reads=true`, `--direct-flush-compaction=true`)

This document records bare-metal **Linux NVMe** Direct I/O benchmarks for `rocksdb-kv`, run over **RESP2 (raw TCP)** so protocol framing stays well above storage limits. For a warm-cache comparison of **RESP2 vs. Axum HTTP/1.1 vs. gRPC** on the same `KvStore`, see [`docs/bench-protocols-warm.md`](bench-protocols-warm.md).

By passing `--direct-reads=true` and `--direct-flush-compaction=true` (the server defaults), RocksDB opens SST files with `O_DIRECT` for both user reads and flushes/compactions, bypassing the Linux kernel page cache:
- **Cold SST reads (`fill_cache=false`)**: every read bypasses both RocksDB's block cache and the Linux page cache, isolating `coalesce-multiget` and thread-local `io_uring` under `O_DIRECT`.
- **Warm block-cache reads (`fill_cache=true`)**: hot data is served strictly from RocksDB's bounded LRU block cache (`--block-cache-mb`), with predictable memory accounting and no double-caching in the kernel.

`KvStore::open` sets `cache_index_and_filter_blocks(false)` so SST index and Bloom filter blocks stay on the table-reader heap rather than inside the LRU block cache. Cold `fill_cache=false` runs therefore measure real SST data-block I/O rather than repeated metadata re-reads (see [Metadata Re-Read Pitfall](#note-metadata-re-read-pitfall-cache_index_and_filter_blocks) below).

For the secondary comparison with the Linux kernel page cache enabled (`--direct-reads=false --direct-flush-compaction=false`), see [`docs/bench-os-cache.md`](bench-os-cache.md). For the limiting case where random `MGET x32` keys are spread across hundreds of small SST files (1 key per touched SST), see [`docs/bench-direct-io-spread.md`](bench-direct-io-spread.md).

---

## Hardware & Environment

- **Host**: AWS EC2 `i9ge.3xlarge` (bare-metal NVMe, running directly on the host without Docker)
- **CPU**: 12 physical cores, ARM Neoverse-V3 (`aarch64`, 1 socket, 1 NUMA node)
- **RAM**: 92 GiB
- **OS / Kernel**: Ubuntu 26.04.1 LTS, Linux `7.0.0-1021-aws`
- **Storage**: `/dev/nvme0n1` (`6.8 TiB` local Amazon EC2 Nitro SSD, `xfs`, `512 B` logical/physical block size) mounted at `/mnt/raid`; instance spec is **800,000 Read IOPS / 400,000 Write IOPS** (~`5,086 MiB/s` sustained read bandwidth)
- **Toolchain**: `rustc 1.100.1`, `liburing 2.14` (Ubuntu 26.04 package)
- **Protocol**: RESP2 raw TCP (`examples/bench_kv --protocol resp`, loopback TCP)
- **Dataset**: `50,000` keys × `4,096 B` incompressible values (`197.9 MiB` across 3 compacted SST files; 1 key = 1 random `4,608 B` SST data-block read under `O_DIRECT`)
- **Server config**: `read_workers=16` (swept `12/16/24` in the scaling section), `write_workers=4`, `scan_workers=4`, `max_coalesce=32`, `block_cache=256 MiB`, `direct_reads=true`, `direct_flush_compaction=true`, `cache_index_and_filter_blocks=false`
- **Client load**: `concurrency=512`, sustained 8–22 s cold read runs (`--get-ops 1500000` / `4000000`, `--mget-ops 50000` / `180000`, `--put-ops 150000`, `--batch-write-ops 3000`)

### Reproduction

Running `concurrency=512` over raw TCP opens 512 client sockets and 512 server sockets in the same process (`> 1024` default Ubuntu soft limit), so raise `ulimit -n` first:

```bash
ulimit -n 65536

cargo build --release --no-default-features --example bench_kv && cp target/release/examples/bench_kv ./bench_kv_no_coalesce
cargo build --release --example bench_kv && cp target/release/examples/bench_kv ./bench_kv_no_uring
cargo build --release --features io-uring-multiget --example bench_kv && cp target/release/examples/bench_kv ./bench_kv_uring

for bin in bench_kv_no_coalesce bench_kv_no_uring; do
  ./$bin --protocol resp --data-dir /mnt/raid/bench_dio --value-bytes 4096 \
    --direct-reads=true --direct-flush-compaction=true \
    --read-workers 16 --concurrency 512 \
    --get-ops 1500000 --mget-ops 50000 --put-ops 150000 --batch-write-ops 3000
done

./bench_kv_uring --protocol resp --data-dir /mnt/raid/bench_dio --value-bytes 4096 \
  --direct-reads=true --direct-flush-compaction=true \
  --read-workers 16 --concurrency 512 \
  --get-ops 4000000 --mget-ops 180000 --put-ops 150000 --batch-write-ops 3000
```

---

## Sustained Raw NVMe Baseline (`fio`, `O_DIRECT`)

To establish the underlying storage ceiling on `/mnt/raid` before measuring `rocksdb-kv`, we ran `fio` random `O_DIRECT` reads against a `16 GiB` file with `--ramp_time=5 --runtime=10`:

| `fio` Engine & Block Size | Jobs × QD | IOPS | Bandwidth | Avg `clat` |
| --- | --- | ---: | ---: | ---: |
| `psync` · `4 KiB` (4K-aligned) | 16 × 1 | 209k IOPS | 818 MiB/s | 76.1 µs |
| `psync` · `4,608 B` (512B-aligned, matches SST reads) | 16 × 1 | 183k IOPS | 805 MiB/s | 87.1 µs |
| `psync` · `8 KiB` (8K-aligned) | 16 × 1 | 180k IOPS | 1,405 MiB/s | 88.7 µs |
| `io_uring` · `4 KiB` (4K-aligned) | 12 × 64 | **801k IOPS** | 3,130 MiB/s | 957.2 µs |
| `io_uring` · `4,608 B` (512B-aligned, matches SST reads) | 12 × 32 | **801k IOPS** | 3,521 MiB/s | 477.9 µs |
| `io_uring` · `8 KiB` (8K-aligned) | 12 × 32 | **651k IOPS** | **5,086 MiB/s** | 588.4 µs |

> **EC2 Nitro SSD burst vs. steady state**: Per-2-second `fio` interval logs show that the Nitro SSD allows a short ~2-second burst (`~1.20M–1.27M IOPS`) from idle before its token bucket clamps sharply to the documented **`801k IOPS` / `5,086 MiB/s`** sustained ceiling. Without `--ramp_time` (or with short <2 s runs), both `fio` and `rocksdb-kv` briefly exceed 800k IOPS. All cold `rocksdb-kv` results below run for **8–22 seconds** per workload to measure steady-state performance.

---

## Linux NVMe (`O_DIRECT`, RESP2, `read_workers=16`, `concurrency=512`)

### Cold SST Reads — No Block Cache (`fill_cache=false`, `O_DIRECT`)

| Workload | `coalesce=OFF, uring=OFF` | `coalesce=ON, uring=OFF` | `coalesce=ON, uring=ON` | `uring=ON` vs baseline |
| --- | ---: | ---: | ---: | ---: |
| **GET (cold SST, no-cache)** | 175,307 Cmds/s (685 MB/s, p50 2.92 ms, p99 2.98 ms) | 176,486 Cmds/s (689 MB/s, p50 3.06 ms, p99 3.60 ms) | **500,077 Cmds/s (1,953 MB/s, p50 1.01 ms, p99 1.65 ms)** | **+185% Cmds/s (2.85×)**, **-65% p50** |
| **MGET x32 (cold SST)** | 5,616 Cmds/s / 180k keys/s (702 MB/s, p50 11.38 ms, p99 11.69 ms) | 5,656 Cmds/s / 181k keys/s (707 MB/s, p50 11.31 ms, p99 11.61 ms) | **20,821 Cmds/s / 666k keys/s (2,603 MB/s, p50 3.06 ms, p99 3.33 ms)** | **+271% keys/s (3.71×)**, **-72% p99** |

### Warm Block Cache Reads (`fill_cache=true`) & Writes (Async WAL)

Neither `coalesce-multiget` nor `io_uring` is used on the write path (`SET` / `MSET`); write rows are included as a reference baseline alongside warm block-cache reads:

| Workload | `coalesce=OFF, uring=OFF` | `coalesce=ON, uring=OFF` | `coalesce=ON, uring=ON` |
| --- | ---: | ---: | ---: |
| **GET (warm cache)** | 751,471 Cmds/s (2.94 GB/s, p50 0.65 ms, p99 1.37 ms) | 734,309 Cmds/s (2.87 GB/s, p50 0.66 ms, p99 1.45 ms) | 736,214 Cmds/s (2.88 GB/s, p50 0.66 ms, p99 1.41 ms) |
| **MGET x32 (warm cache)** | 104,233 Cmds/s / 3.34M keys/s (13.03 GB/s, p50 0.54 ms, p99 1.68 ms) | 106,076 Cmds/s / 3.39M keys/s (13.26 GB/s, p50 0.54 ms, p99 1.59 ms) | 106,176 Cmds/s / 3.40M keys/s (13.27 GB/s, p50 0.54 ms, p99 1.54 ms) |
| **SET (async WAL)** | 253,681 Cmds/s (991 MB/s, p50 0.22 ms, p99 0.48 ms) | 247,486 Cmds/s (967 MB/s, p50 0.23 ms, p99 0.49 ms) | 251,747 Cmds/s (983 MB/s, p50 0.22 ms, p99 0.49 ms) |
| **MSET x32 (async WAL)** | 11,188 Cmds/s / 358k keys/s (1.40 GB/s) | 11,964 Cmds/s / 383k keys/s (1.50 GB/s) | 11,452 Cmds/s / 366k keys/s (1.43 GB/s) |

---

## Scaling Toward the Sustained `800k`-IOPS NVMe Ceiling (`read_workers` × `mget-batch`)

With 3 compacted SST files, RocksDB's `MultiGet` submits `io_uring` `MultiRead` per SST file (without Folly coroutines). Increasing `--mget-batch` from `32` to `64` and `128` raises the per-SST `io_uring` submission depth from ~11 to ~43 I/Os per worker. Each `MGET` row below ran for **11–22 seconds** (`7.7M–16.6M` uncached keys per run) after a multi-second `GET` phase so Nitro's burst bucket was already drained (`coalesce=ON, uring=ON`, `concurrency=512`):

| `read_workers` | `mget-batch` | Cold `O_DIRECT` `GET` (Cmds/s · p50 / p99) | Cold `O_DIRECT` `MGET` (Keys/s · MB/s · p50 / p99) | % of Sustained `fio` 4.6K `io_uring` (`801k` IOPS) |
| ---: | ---: | ---: | ---: | ---: |
| 12 | 32 | 485,599 · 1.03 / 1.64 ms | 582,188 keys/s · 2,274 MB/s · 3.51 / 3.79 ms | 73% |
| 12 | 64 | 485,974 · 1.02 / 1.67 ms | 651,923 keys/s · 2,547 MB/s · 6.26 / 6.71 ms | 81% |
| 12 | 128 | 486,291 · 1.03 / 1.63 ms | 693,411 keys/s · 2,709 MB/s · 11.78 / 12.57 ms | 87% |
| 16 | 32 | 501,301 · 1.00 / 1.63 ms | 664,811 keys/s · 2,597 MB/s · 3.07 / 3.34 ms | 83% |
| 16 | 64 | 501,554 · 1.00 / 1.63 ms | 714,404 keys/s · 2,791 MB/s · 5.72 / 6.13 ms | 89% |
| 16 | 128 | 499,158 · 1.01 / 1.65 ms | 738,302 keys/s · 2,884 MB/s · 11.08 / 11.85 ms | 92% |
| 24 | 32 | 507,129 · 1.00 / 1.72 ms | 732,601 keys/s · 2,862 MB/s · 2.79 / 3.13 ms | 91% |
| 24 | 64 | 509,248 · 1.00 / 1.70 ms | 747,384 keys/s · 2,920 MB/s · 5.47 / 6.32 ms | **93%** |
| 24 | 128 | **510,377** · **0.99 / 1.71 ms** | **747,788 keys/s** · **2,921 MB/s** · 10.92 / 13.13 ms | **93%** |

At `read_workers=24` and `mget-batch=64..128`, `rocksdb-kv` plateaus at **747k–748k uncached 4 KiB keys/s (`2.92 GB/s` user payload, `~3.29 GB/s` raw SST block reads with CRC32C verification)** over loopback TCP — reaching **93%** of `i9ge.3xlarge`'s sustained `801k` IOPS `fio` NVMe ceiling. Moving from batch `64` to `128` at `rw=24` doubles batch latency (`5.47 ms` → `10.92 ms` p50) with no additional throughput because the Nitro SSD's sustained IOPS cap is already saturated.

---

## Note: Metadata Re-Read Pitfall (`cache_index_and_filter_blocks`)

Earlier in development, `KvStore::open` set `bb.set_cache_index_and_filter_blocks(true)`. When a cold benchmark ran `fill_cache=false` immediately against an empty LRU block cache, `strace` showed every single cold `GET` issuing three `O_DIRECT` `pread64` syscalls — re-reading the same **21 KiB Bloom filter** and **200 KiB SST index** (`222 KiB` of metadata) synchronously from NVMe before reading the `4.6 KiB` data block (`666 KiB` of synchronous `pread64` metadata per `MGET x32`, accounting for 76% of total syscall time).

That collapsed cold RESP2 throughput on `i9ge` (`read_workers=16`) to **12k Cmds/s** (`OFF/OFF`) / **96k–100k Cmds/s** (`ON/OFF`, `ON/ON`) on `GET`, and **109k–113k keys/s** on `MGET x32` — masking both the `183k` `psync` baseline and the `801k` `io_uring` ceiling. Setting `bb.set_cache_index_and_filter_blocks(false)` keeps SST index and Bloom filter blocks (~660 KiB total here) resident on the table-reader heap so `fill_cache=false` accurately measures cold data-block reads.

---

## Key Takeaways

1. **`coalesce-multiget` + thread-local `io_uring` breaks past the synchronous `pread` ceiling**: With 16 read workers and `uring=OFF`, both bare `GET` and coalesced `MGET x32` hit the 16-thread `psync` NVMe limit (`175k–181k` ops/s vs. `183k` `fio` `psync`). Pairing `coalesce-multiget` with thread-local `io_uring` lets each worker submit multiple `O_DIRECT` reads in a single `io_uring_enter` call, lifting single-key cold `GET` by **+185% (2.85×)** (`175k → 500k Cmds/s`, `1.95 GB/s`, p50 `-65%`) and `MGET x32` by **+271% (3.71×)** (`180k → 666k keys/s`, `2.60 GB/s`, p99 `-72%`).
2. **End-to-end TCP reads reach 93% of sustained raw NVMe IOPS**: Scaling to `read_workers=24` and `mget-batch=64` sustains **747k–748k uncached 4 KiB keys/s (`2.92 GB/s`)** over loopback RESP2 — 93% of `i9ge.3xlarge`'s `801k` IOPS `fio` ceiling, without Folly or C++20 coroutines.
3. **No warm-cache read regression**: When hot keys are served from RocksDB's bounded LRU block cache (`fill_cache=true`), all feature combinations sit at full parity — **~734k–751k Cmds/s (`~2.9 GB/s`)** on `GET` and **~3.34M–3.40M keys/s (`~13.3 GB/s`)** on `MGET x32`. Async-WAL writes (which do not use `coalesce-multiget` or `io_uring`) run at **~250k Cmds/s** on `SET` and **~358k–383k keys/s** on `MSET x32`.
