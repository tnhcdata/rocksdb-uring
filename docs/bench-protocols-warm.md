# Multi-Protocol Benchmark: Warm Block Cache (Bare-Metal Linux `i9ge.3xlarge`)

This benchmark compares all three frontends in `rocksdb-kv` — **RESP2 (raw TCP)**, **Axum HTTP/1.1**, and **gRPC (`tonic` HTTP/2)** — on bare-metal Linux with **`coalesce-multiget` + `io-uring-multiget`** and Direct I/O (`--direct-reads=true --direct-flush-compaction=true`, `--block-cache-mb 256`, `cache_index_and_filter_blocks=false`), using `read_workers=16`, `concurrency=512` (and `256` reference), and `channels=8` for gRPC.

Serving reads out of a warm `256 MiB` RocksDB LRU block cache (`fill_cache=true`) removes NVMe latency completely while keeping the server in its default Direct I/O configuration, isolating the **protocol, framing, and serialization overhead** of each frontend on the exact same `KvStore`.

For cold `O_DIRECT` storage behavior (`fill_cache=false`), `fio` NVMe baselines, and `io_uring` scaling on the same host, see [`docs/bench-direct-io.md`](bench-direct-io.md).

---

## Hardware & Environment

- **Host**: AWS EC2 `i9ge.3xlarge` (12-core ARM Neoverse-V3, 92 GiB RAM, Ubuntu 26.04.1 LTS / Linux `7.0.0-1021-aws`, `6.8 TiB` Nitro SSD XFS at `/mnt/raid`)
- **Toolchain**: `rustc 1.100.1`, `liburing 2.14` (Ubuntu 26.04 package)
- **Features**: `--features io-uring-multiget` + default `coalesce-multiget`
- **Dataset**: `50,000` keys × `4,096 B` incompressible values (`197.9 MiB` across 3 compacted SST files; `16,384`-key working set warmed into the `256 MiB` LRU block cache)
- **Server config**: `read_workers=16`, `write_workers=4`, `scan_workers=4`, `max_coalesce=32`, `block_cache=256 MiB`, `direct_reads=true`, `direct_flush_compaction=true`, `cache_index_and_filter_blocks=false`
- **Client load**: `concurrency=512` (and `concurrency=256` reference below), `channels=8` (gRPC), `--get-ops 1000000` (`4000000` RESP2 `conc=512`), `--mget-ops 60000` (`180000` RESP2 `conc=512`), `--put-ops 150000`, `--batch-write-ops 3000`

*(Note: Axum HTTP/1.1 exposes single-key REST routes `GET|PUT|DELETE /kv/{key}` and does not define a `MultiGet` or batch-write endpoint.)*

### Reproduction

```bash
ulimit -n 65536

cargo build --release --features io-uring-multiget --example bench_kv

for conc in 512 256; do
  for proto in resp http grpc; do
    ./target/release/examples/bench_kv \
      --protocol $proto --data-dir /mnt/raid/bench_proto --value-bytes 4096 \
      --direct-reads=true --direct-flush-compaction=true \
      --block-cache-mb 256 --read-workers 16 --concurrency $conc --channels 8 \
      --get-ops 1000000 --mget-ops 60000 --put-ops 150000 --batch-write-ops 3000
  done
done
```

---

## 1. Warm Block Cache & Writes (`concurrency=512`)

| Protocol | Warm `Get` (Ops/s · GB/s · p50 / p99) | Warm `MultiGet x32` (Ops/s · Keys/s · GB/s · p50 / p99) | Async-WAL `Put` / `SET` (Ops/s · MB/s · p50 / p99) | Async-WAL `Batch x32` (Keys/s · GB/s) |
| --- | ---: | ---: | ---: | ---: |
| **RESP2 (raw TCP)** | **736,214 Cmds/s** · 2.88 GB/s · 0.66 / 1.41 ms | **106,176 Cmds/s** · **3.40M keys/s** · **13.27 GB/s** · 0.54 / 1.54 ms | **251,747 Cmds/s** · 983 MB/s · 0.22 / 0.49 ms | **366k keys/s** · 1.43 GB/s |
| **Axum HTTP/1.1** | **602,704 Reqs/s** · 2.35 GB/s · 0.80 / 1.76 ms | *(N/A — single-key REST route)* | **218,602 Reqs/s** · 854 MB/s · 0.26 / 0.69 ms | *(N/A)* |
| **gRPC (`tonic` HTTP/2)** | **244,727 RPCs/s** · 0.96 GB/s · 2.04 / 3.82 ms | **63,117 RPCs/s** · **2.02M keys/s** · **7.89 GB/s** · 0.97 / 1.87 ms | **172,679 RPCs/s** · 675 MB/s · 0.33 / 1.01 ms | **338k keys/s** · 1.32 GB/s |

---

## 2. Reference at `concurrency=256` (Half the Latency, Comparable Throughput)

At `concurrency=256`, single-key warm `Get` median and p99 latencies drop by roughly half across all three protocols with nearly unchanged peak throughput:

| Protocol | Warm `Get` (Ops/s · GB/s · p50 / p99) | Warm `MultiGet x32` (Ops/s · Keys/s · GB/s · p50 / p99) | Async-WAL `Put` / `SET` (Ops/s · MB/s · p50 / p99) | Async-WAL `Batch x32` (Keys/s · GB/s) |
| --- | ---: | ---: | ---: | ---: |
| **RESP2 (raw TCP)** | **727,793 Cmds/s** · 2.84 GB/s · **0.34 / 0.68 ms** | **106,001 Cmds/s** · **3.39M keys/s** · **13.25 GB/s** · 0.53 / 1.61 ms | **249,313 Cmds/s** · 974 MB/s · 0.23 / 0.48 ms | **375k keys/s** · 1.46 GB/s |
| **Axum HTTP/1.1** | **611,962 Reqs/s** · 2.39 GB/s · **0.40 / 0.74 ms** | *(N/A — single-key REST route)* | **217,171 Reqs/s** · 848 MB/s · 0.27 / 0.68 ms | *(N/A)* |
| **gRPC (`tonic` HTTP/2)** | **241,967 RPCs/s** · 0.95 GB/s · **1.04 / 1.89 ms** | **63,770 RPCs/s** · **2.04M keys/s** · **7.97 GB/s** · 0.97 / 1.80 ms | **175,346 RPCs/s** · 685 MB/s · 0.33 / 0.98 ms | **380k keys/s** · 1.49 GB/s |

---

## Key Takeaways

1. **Protocol framing determines single-key warm `Get` throughput**:
   - **RESP2** reaches **728k–736k Cmds/s (`2.88 GB/s`)** — **3.0× faster than gRPC (`242k–245k RPCs/s`)** and **1.20× faster than HTTP/1.1 (`603k–612k Reqs/s`)** — because RESP2 uses minimal framing over raw keep-alive TCP without HTTP/2 stream multiplexing or protobuf framing overhead.
   - **Axum HTTP/1.1** reaches **603k–612k Reqs/s (`2.39 GB/s`, p50 `0.40 ms` at `conc=256`)**, showing how lightweight raw `application/octet-stream` HTTP/1.1 is without JSON or `serde`.
2. **Batching (`MultiGet x32`) narrows the protocol gap and drives loopback memory bandwidth**:
   - Amortizing per-request overhead across 32 keys pushes **RESP2** to **3.39M–3.40M keys/s (`13.27 GB/s`)** and **gRPC** to **2.02M–2.04M keys/s (`7.97 GB/s`)** with `4 KiB` values.
3. **Async-WAL writes converge under batching**:
   - Single-key writes still reflect protocol overhead (`249k–252k` RESP2 vs. `217k–219k` HTTP/1.1 vs. `173k–175k` gRPC), while `Batch x32` writes converge across RESP2 and gRPC at **338k–380k keys/s (`1.32–1.49 GB/s`)** because RocksDB WAL/memtable throughput becomes the shared bottleneck.
