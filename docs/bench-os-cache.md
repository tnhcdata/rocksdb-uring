# RocksDB Benchmarks: OS Page Cache Enabled (`--direct-reads=false`, `--direct-flush-compaction=false`)

This document records bare-metal **Linux** reference benchmarks with the Linux kernel page cache enabled, run over **RESP2 (raw TCP)** on the exact same `i9ge.3xlarge` host and configuration as [`docs/bench-direct-io.md`](bench-direct-io.md) so the only variable is OS page caching.

When the dataset (`197.9 MiB`) fits inside available RAM (`92 GiB`), the Linux kernel page cache serves even `fill_cache=false` SST reads synchronously from kernel memory (`pread`) instead of hitting NVMe. Use these numbers as a **secondary reference** for page-cache-resident workloads and kernel copy/checksum overhead; for true `O_DIRECT` storage behavior (working sets larger than RAM), see [`docs/bench-direct-io.md`](bench-direct-io.md).

`KvStore::open` sets `cache_index_and_filter_blocks(false)` so SST index and Bloom filter blocks stay on the table-reader heap rather than being re-read from the page cache on every `fill_cache=false` lookup.

---

## Hardware & Environment

- **Host**: AWS EC2 `i9ge.3xlarge` (12-core ARM Neoverse-V3, 92 GiB RAM, Ubuntu 26.04.1 LTS / Linux `7.0.0-1021-aws`, `6.8 TiB` Nitro SSD XFS at `/mnt/raid`)
- **Toolchain**: `rustc 1.100.1`, `liburing 2.14` (Ubuntu 26.04 package)
- **Protocol**: RESP2 raw TCP (`examples/bench_kv --protocol resp`, loopback TCP)
- **Dataset**: `50,000` keys × `4,096 B` incompressible values (`197.9 MiB` across 3 compacted SST files)
- **Server config**: `read_workers=16`, `write_workers=4`, `scan_workers=4`, `max_coalesce=32`, `block_cache=256 MiB`, `direct_reads=false`, `direct_flush_compaction=false`, `cache_index_and_filter_blocks=false`
- **Client load**: `concurrency=512`, `--get-ops 2000000`, `--mget-ops 150000`, `--put-ops 150000`, `--batch-write-ops 3000`

### Reproduction

```bash
ulimit -n 65536

for bin in bench_kv_no_coalesce bench_kv_no_uring bench_kv_uring; do
  ./$bin --protocol resp --data-dir /mnt/raid/bench_os --value-bytes 4096 \
    --direct-reads=false --direct-flush-compaction=false \
    --read-workers 16 --concurrency 512 \
    --get-ops 2000000 --mget-ops 150000 --put-ops 150000 --batch-write-ops 3000
done
```

---

## Linux (Kernel Page Cache Enabled, RESP2, `read_workers=16`, `concurrency=512`)

### Cold SST Reads — No Block Cache (`fill_cache=false`, OS Page Cache)

| Workload | `coalesce=OFF, uring=OFF` | `coalesce=ON, uring=OFF` | `coalesce=ON, uring=ON` |
| --- | ---: | ---: | ---: |
| **GET (cold SST, no-cache)** | 694,849 Cmds/s (2.71 GB/s, p50 0.69 ms, p99 1.63 ms) | 687,069 Cmds/s (2.68 GB/s, p50 0.69 ms, p99 1.70 ms) | 690,200 Cmds/s (2.70 GB/s, p50 0.69 ms, p99 1.68 ms) |
| **MGET x32 (cold SST)** | 75,178 Cmds/s / 2.41M keys/s (9.40 GB/s, p50 0.81 ms, p99 1.85 ms) | 75,389 Cmds/s / 2.41M keys/s (9.42 GB/s, p50 0.80 ms, p99 1.89 ms) | 75,930 Cmds/s / 2.43M keys/s (9.49 GB/s, p50 0.80 ms, p99 1.83 ms) |

### Warm Block Cache Reads (`fill_cache=true`) & Writes (Async WAL)

Neither `coalesce-multiget` nor `io_uring` is used on the write path (`SET` / `MSET`); write rows are shown as reference baselines alongside warm block-cache reads:

| Workload | `coalesce=OFF, uring=OFF` | `coalesce=ON, uring=OFF` | `coalesce=ON, uring=ON` |
| --- | ---: | ---: | ---: |
| **GET (warm cache)** | 744,494 Cmds/s (2.91 GB/s, p50 0.66 ms, p99 1.36 ms) | 737,126 Cmds/s (2.88 GB/s, p50 0.66 ms, p99 1.43 ms) | 738,796 Cmds/s (2.89 GB/s, p50 0.65 ms, p99 1.48 ms) |
| **MGET x32 (warm cache)** | 107,906 Cmds/s / 3.45M keys/s (13.49 GB/s, p50 0.53 ms, p99 1.49 ms) | 106,942 Cmds/s / 3.42M keys/s (13.37 GB/s, p50 0.54 ms, p99 1.51 ms) | 108,786 Cmds/s / 3.48M keys/s (13.60 GB/s, p50 0.53 ms, p99 1.47 ms) |
| **SET (async WAL)** | 253,904 Cmds/s (992 MB/s, p50 0.22 ms, p99 0.48 ms) | 249,902 Cmds/s (976 MB/s, p50 0.23 ms, p99 0.49 ms) | 251,204 Cmds/s (981 MB/s, p50 0.23 ms, p99 0.47 ms) |
| **MSET x32 (async WAL)** | 11,687 Cmds/s / 374k keys/s (1.46 GB/s) | 11,451 Cmds/s / 366k keys/s (1.43 GB/s) | 11,298 Cmds/s / 362k keys/s (1.41 GB/s) |

---

## Key Takeaways

1. **OS page cache masks storage bottlenecks when the dataset fits in RAM**: With the `197.9 MiB` dataset resident in Linux kernel memory, cold `MGET x32` reaches **2.41M–2.43M keys/s (`9.49 GB/s`)** (**3.6×** faster than Direct I/O `io_uring`'s `666k keys/s`), while single-key cold `GET` hits **~690k Cmds/s (`2.70 GB/s`)** — nearly matching warm block-cache speed. This is accurate for RAM-resident deployments, but hides the NVMe bottlenecks that appear once working sets exceed RAM.
2. **`io_uring` provides no meaningful gain when reads hit the Linux page cache**: Because synchronous `pread` returns directly from kernel RAM without waiting on the NVMe device, `coalesce=ON, uring=ON` sits flat against `uring=OFF` (`690k` vs. `695k` on `GET`; `2.43M` vs. `2.41M` on `MGET x32`). Under `O_DIRECT` in [`docs/bench-direct-io.md`](bench-direct-io.md), the same `io_uring` path delivers **+185% (2.85×)** on `GET` and **+271% (3.71×)** on `MGET x32`.
3. **Warm RocksDB block cache still outperforms the OS page cache on batched reads**: Serving directly from RocksDB's uncompressed LRU block cache (`fill_cache=true`) reaches **3.42M–3.48M keys/s (`13.60 GB/s`)** on `MGET x32` — **+42% to +43%** faster than OS page-cache `MGET x32` (`2.41M–2.43M keys/s`) because it avoids kernel `pread` copies and per-block CRC32C verification.
4. **Async-WAL writes are identical to `O_DIRECT`**: With the same write volume (`150k` `SET` + `3k` `MSET x32`), `SET` (`~251k Cmds/s`) and `MSET x32` (`~362k–374k keys/s`) match [`docs/bench-direct-io.md`](bench-direct-io.md).
