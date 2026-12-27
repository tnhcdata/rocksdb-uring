# RocksDB Benchmarks: Direct I/O Across Many Small SSTs (`1M` Keys, `500` SST Files)

This document tests the limiting case of RocksDB `io_uring` on bare-metal Linux NVMe (`i9ge.3xlarge`): spreading random `MGET x32` and `GET` requests across **many small SST files** (`1,000,000` keys × `4,096 B` = `3,961 MiB` across `500` × `8 MiB` SSTs, averaging `~1.03` keys per touched SST), using the same RESP2 Direct I/O setup as [`docs/bench-direct-io.md`](bench-direct-io.md).

It compares all four build modes in `rocksdb-kv`:
- **`coalesce=OFF, uring=OFF`** (`--no-default-features`) — `flume` read worker pool + synchronous `pread`.
- **`coalesce=ON, uring=OFF`** (default) — `flume` read pool + opportunistic `Get -> MultiGet` coalescing + `pread`.
- **`coalesce=ON, uring=ON`** (`--features io-uring-multiget`) — `flume` read pool + thread-local `liburing` (no Folly; submits `io_uring` `MultiRead` **one SST file at a time**).
- **`io-uring-coroutines`** (`--features io-uring-coroutines`) — no `flume` read worker pool; dispatches directly to RocksDB's C++20 coroutine `DB::GetAsync` / `DB::MultiGetAsync` on Folly's `IoUringBackend` executor (**cross-SST parallel `io_uring`**).

## Read Path & `io_uring` Lifetime Architecture

![Read path comparison: flume worker pool vs. Folly io-uring-coroutines](assets/read-paths-comparison.svg)

![io_uring buffer lifetime and cancellation safety](assets/iouring-lifetime.svg)

---

## Hardware & Environment

- **Host**: AWS EC2 `i9ge.3xlarge` (12-core ARM Neoverse-V3, 92 GiB RAM, Ubuntu 26.04.1 LTS / Linux `7.0.0-1021-aws`, `6.8 TiB` Nitro SSD XFS at `/mnt/raid`, `801k` IOPS sustained `fio` ceiling)
- **Toolchain**: `rustc 1.100.1`; `liburing 2.14` (Ubuntu 26.04 package) for standard `--features io-uring-multiget` builds, and `gcc-14`/`g++-14` + `liburing 2.15` + Folly (built from source by `rust-rocksdb v0.55.0` `scripts/build_folly.sh`, which requires `liburing >= 2.15` headers for Folly's `IoUringZeroCopyBufferPool`) for `--features io-uring-coroutines`
- **Protocol**: RESP2 raw TCP (`examples/bench_kv --protocol resp`, loopback TCP)
- **Dataset**: `1,000,000` keys × `4,096 B` incompressible values (`3,961.1 MiB`, 20× the dataset in `bench-direct-io.md`)
  - Primary matrix: `--sst-target-mb 8` → **`500` SST files** (`~7.9 MiB` each; `MGET x32` averages `1.03` keys per touched SST)
  - SST-size sweep: `--sst-target-mb` swept across `512`, `256`, `128`, `64`, `32`, `16`, and `8` MiB (`8` to `500` SST files)
- **Server config**: `read_workers=16` (also swept `4/8/12/32/64`), `write_workers=4`, `scan_workers=4`, `max_coalesce=32`, `block_cache=256 MiB`, `direct_reads=true`, `direct_flush_compaction=true`, `cache_index_and_filter_blocks=false`
- **Client load**: `concurrency=512` (effective `get=512`, `mget=64`, `put=64`, `batch=32`), sustained cold read runs (`--get-ops 1500000` / `4000000`, `--mget-ops 50000` / `500000`, `--put-ops 150000`, `--batch-write-ops 3000`)

### Reproduction

```bash
ulimit -n 65536

# Standard builds (no Folly)
for bin in bench_kv_no_coalesce bench_kv_no_uring bench_kv_uring; do
  ./$bin --protocol resp --data-dir /mnt/raid/bench_spread \
    --keys 1000000 --value-bytes 4096 --sst-target-mb 8 \
    --direct-reads=true --direct-flush-compaction=true \
    --read-workers 16 --concurrency 512 \
    --get-ops 1500000 --mget-ops 50000 --put-ops 150000 --batch-write-ops 3000
done

# Full cross-SST Folly C++20 coroutines (requires ROCKSDB_FOLLY_INSTALL_PATH + liburing >= 2.15)
./bench_kv_coroutines --protocol resp --data-dir /mnt/raid/bench_spread \
  --keys 1000000 --value-bytes 4096 --sst-target-mb 8 \
  --direct-reads=true --direct-flush-compaction=true \
  --read-workers 16 --concurrency 512 \
  --get-ops 4000000 --mget-ops 500000 --put-ops 150000 --batch-write-ops 3000
```

---

## Linux NVMe (`O_DIRECT`, RESP2, `1M` Keys / `500` SSTs, `read_workers=16`, `concurrency=512`)

### Cold SST Reads — No Block Cache (`fill_cache=false`, `O_DIRECT`)

| Workload | `coalesce=OFF, uring=OFF` | `coalesce=ON, uring=OFF` | `coalesce=ON, uring=ON` (per-SST) | **`io-uring-coroutines` (Folly coroutines)** |
| --- | ---: | ---: | ---: | ---: |
| **GET (cold SST, no-cache)** | 173,816 Cmds/s (679 MB/s, p50 2.94 ms, p99 3.01 ms) | 171,604 Cmds/s (670 MB/s, p50 3.15 ms, p99 3.69 ms) | 174,899 Cmds/s (683 MB/s, p50 3.09 ms, p99 3.66 ms, **+0.6%**) | **501,453 Cmds/s (1,959 MB/s, p50 0.94 ms, p99 2.40 ms, +189% / 2.89×)** |
| **MGET x32 (cold SST)** | 5,514 Cmds/s / 176k keys/s (689 MB/s, p50 11.59 ms, p99 11.88 ms) | 5,517 Cmds/s / 177k keys/s (690 MB/s, p50 11.59 ms, p99 11.87 ms) | 5,649 Cmds/s / 181k keys/s (706 MB/s, p50 11.33 ms, p99 11.70 ms, **+2.4%**) | **27,389 Cmds/s / 876k keys/s\* (3,424 MB/s, p50 1.88 ms, p99 8.22 ms, ~4.6×–5.0×)** |

*\*`/proc/diskstats` per-second sampling during the 18 s `io-uring-coroutines` `MGET x32` run confirms 100% real `O_DIRECT` physical NVMe reads on `nvme0n1`: ~`900k` IOPS during Nitro SSD burst windows and **`805k–808k` IOPS** sustained once clamped — saturating **100%** of `i9ge.3xlarge`'s `801k` IOPS `fio` ceiling.*

### Warm Block Cache Reads (`fill_cache=true`) & Writes (Async WAL)

Neither `coalesce-multiget`, `io-uring-multiget`, nor `io-uring-coroutines` is used on the write path (`SET` / `MSET`); write rows are shown as reference baselines alongside warm block-cache reads:

| Workload | `coalesce=OFF, uring=OFF` | `coalesce=ON, uring=OFF` | `coalesce=ON, uring=ON` | `io-uring-coroutines` (Folly coroutines) |
| --- | ---: | ---: | ---: | ---: |
| **GET (warm cache)** | 747,648 Cmds/s (2.92 GB/s, p50 0.65 ms, p99 1.36 ms) | 737,068 Cmds/s (2.88 GB/s, p50 0.65 ms, p99 1.46 ms) | 731,160 Cmds/s (2.86 GB/s, p50 0.66 ms, p99 1.44 ms) | 640,912 Cmds/s (2.50 GB/s, p50 0.70 ms, p99 2.32 ms) |
| **MGET x32 (warm cache)** | 101,621 Cmds/s / 3.25M keys/s (12.70 GB/s, p50 0.56 ms, p99 1.64 ms) | 101,281 Cmds/s / 3.24M keys/s (12.66 GB/s, p50 0.56 ms, p99 1.61 ms) | 98,299 Cmds/s / 3.15M keys/s (12.29 GB/s, p50 0.57 ms, p99 1.66 ms) | 85,162 Cmds/s / 2.73M keys/s (10.65 GB/s, p50 0.53 ms, p99 3.07 ms) |
| **SET (async WAL)** | 245,478 Cmds/s (959 MB/s, p50 0.23 ms, p99 0.49 ms) | 250,686 Cmds/s (979 MB/s, p50 0.23 ms, p99 0.50 ms) | 250,583 Cmds/s (979 MB/s, p50 0.23 ms, p99 0.48 ms) | 248,243 Cmds/s (970 MB/s, p50 0.23 ms, p99 0.50 ms) |
| **MSET x32 (async WAL)** | 11,439 Cmds/s / 366k keys/s (1.43 GB/s) | 11,794 Cmds/s / 377k keys/s (1.47 GB/s) | 11,178 Cmds/s / 358k keys/s (1.40 GB/s) | 11,528 Cmds/s / 369k keys/s (1.44 GB/s) |

---

## How Per-SST `io-uring-multiget` vs. Cross-SST `io-uring-coroutines` Scales With SST Count (`read_workers=16`)

Holding the dataset fixed at `1,000,000` keys (`~3,958 MiB`) and sweeping `--sst-target-mb` from `512 MiB` down to `8 MiB` (`concurrency=512`) shows per-SST `io-uring-multiget` tracking the theoretical overlap (`E[keys / touched SST] = 32 / (N × (1 - ((N - 1) / N)^32))`) down to ~1×, while `io-uring-coroutines` stays flat at full NVMe saturation regardless of SST count:

| `--sst-target-mb` | SST Files (`N`) | Expected Keys / Touched SST (`MGET x32`) | Per-SST `io-uring-multiget` Cold `GET` / `MGET x32` | Cross-SST `io-uring-coroutines` Cold `GET` / `MGET x32` |
| ---: | ---: | ---: | ---: | ---: |
| `64` *(50k keys ref)* | 3 | 10.67 | 500k / 666k keys/s (+271%) | **513k / 747k keys/s** (+316%) |
| `512` | 8 | 4.05 | 378k / 465k keys/s (+164%) | *(saturated)* |
| `256` | 16 | 2.28 | 295k / 334k keys/s (+89%) | *(saturated)* |
| `128` | 31 | 1.59 | 237k / 256k keys/s (+45%) | *(saturated)* |
| `64` *(RocksDB default)* | 59 | 1.29 | 205k / 217k keys/s (+23%) | **502k / 844k\* keys/s** (~4.6×) |
| `32` | 112 | 1.15 | 190k / 198k keys/s (+12%) | *(saturated)* |
| `16` | 250 | 1.06 | 179k / 186k keys/s (+5%) | *(saturated)* |
| `8` | 500 | 1.03 | 175k / 181k keys/s (+2.4%) | **501k / 876k\* keys/s** (~4.6×–5.0×) |

---

## Thread Count Scaling on `500` SSTs (`read_workers` Sweep)

Comparing OS thread scaling (`flume` workers) against Folly `IoUringBackend` EventBase threads on the `500`-SST (`1M` keys) database:

| Mode (`500` SSTs, `1M` keys) | `read_workers` | Cold `O_DIRECT` `GET` (Cmds/s · p50 / p99) | Cold `O_DIRECT` `MGET x32` (Keys/s · p50 / p99) |
| --- | ---: | ---: | ---: |
| `io-uring-coroutines` (Folly `IoUringBackend`) | 4 | 452,501 · 1.09 / 2.22 ms | 408,182 keys/s · 1.01 / 21.58 ms |
| `io-uring-coroutines` (Folly `IoUringBackend`) | 8 | 480,004 · 1.01 / 2.48 ms | 730,927 keys/s · 0.68 / 20.60 ms |
| **`io-uring-coroutines` (Folly `IoUringBackend`)** | **12** | **508,496 · 0.94 / 2.30 ms** | **853,618\* keys/s · 1.79 / 10.92 ms** |
| **`io-uring-coroutines` (Folly `IoUringBackend`)** | **16** | **501,453 · 0.94 / 2.40 ms** | **876,453\* keys/s · 1.88 / 8.22 ms** |
| `coalesce=ON, uring=ON` (`flume` pool) | 16 | 174,899 · 3.09 / 3.66 ms | 180,754 keys/s · 11.33 / 11.70 ms |
| `coalesce=ON, uring=ON` (`flume` pool) | 32 | 297,307 · 1.51 / 3.72 ms | 335,398 keys/s · 6.10 / 6.45 ms |
| `coalesce=ON, uring=ON` (`flume` pool) | 64 | 406,900 · 0.86 / 4.40 ms | 552,746 keys/s · 3.68 / 4.11 ms |
| `coalesce=OFF, uring=OFF` (`flume` pool) | 64 | 489,603 · 1.03 / 1.73 ms | 544,163 keys/s · 3.74 / 4.13 ms |

*\*Values marked `*` include Nitro SSD burst windows; steady-state `/proc/diskstats` confirms `805k–808k` sustained physical IOPS (see footnote under the primary Cold SST table above).*

---

## Key Takeaways

1. **Per-SST `io-uring-multiget` loses its speedup when keys fan out across many SSTs**: At `500` SSTs (`~1.03` keys per touched SST), per-SST `io_uring` drops to **+0.6%** on cold `GET` and **+2.4%** on cold `MGET x32`; even at RocksDB's default `64 MiB` SST size (`59` SSTs on `4 GiB`), it drops to **+23%**.
2. **Folly C++20 coroutines (`--features io-uring-coroutines`) keep NVMe utilization flat across SST counts**: `DB::GetAsync` and `DB::MultiGetAsync` overlap `O_DIRECT` `io_uring` reads across arbitrary SST files using only **12–16** `IoUringBackend` threads (1 per CPU core), holding **~501k–508k Cmds/s** on single-key cold `GET` and saturating **100%** of `i9ge`'s sustained `805k–808k` IOPS NVMe ceiling (`844k–876k keys/s` including Nitro burst) on `MGET x32` across `3`, `59`, and `500` SSTs alike.
3. **Coalescing hurts single-key `GET` when per-SST overlap is ~1 and `read_workers` is large**: At `read_workers=64` on `500` SSTs, `coalesce=OFF` beats `coalesce=ON` by **+20%** (`490k` vs. `407k`) with **2.5× lower p99** (`1.73 ms` vs. `4.40 ms`), because draining `32`-key batches from `512` in-flight requests leaves most of the `64` workers idle (`512 / 32 = 16` batches) and forces each `GET` to wait for all `~31` sequential SST reads in the batch.
4. **Warm-cache overhead trade-off**: Because the `io-uring-coroutines` C++ bridge allocates a self-owning request struct and copies bytes across the FFI callback, warm block-cache reads on `500` SSTs are **~13%–16% slower** (`641k` vs. `731k–748k` on `GET`; `2.73M` vs. `3.15M–3.25M` on `MGET x32`) than direct pinned reads on the `flume` pool — a modest cost for workloads dominated by cold NVMe reads across large multi-SST databases.
