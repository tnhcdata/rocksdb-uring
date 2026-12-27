# Async → Sync Handoff Benchmarks (`examples/bench_handoff.rs`)

When building a high-QPS async Rust server (Tokio) in front of a synchronous storage engine like RocksDB, every request has to cross the **async → sync boundary**: Tokio worker threads must never block on disk I/O or RocksDB locks, so requests are offloaded onto synchronous OS threads.

Before tuning RocksDB itself, we built a controlled microbenchmark ([`examples/bench_handoff.rs`](../examples/bench_handoff.rs), without RocksDB or network I/O) to isolate the handoff cost and compare the four common patterns used in Tokio services.

---

## Hardware & Environment

- **Host**: Apple M4 (10 cores, 32 GiB RAM), macOS (`aarch64`)
- **Toolchain**: `rustc 1.100.1` (`--release`)

### Reproduction

```bash
# Build once
cargo build --release --example bench_handoff

# Test 1: Pure handoff, N = 1 worker, 32 callers
./target/release/examples/bench_handoff \
  --workers 1 --callers 32 --work-ns 0 --secs 2 \
  --rates 10000,50000,100000,200000,300000

# Test 2: Pure handoff, N = 2 workers, 32 callers
./target/release/examples/bench_handoff \
  --workers 2 --callers 32 --work-ns 0 --secs 2 \
  --rates 10000,50000,100000,200000,300000,400000

# Test 3: Fast sync CPU work (~2 us), N = 2 workers, 128 callers
./target/release/examples/bench_handoff \
  --workers 2 --callers 128 --work-ns 2000 --secs 2 \
  --rates 50000,150000,300000
```

---

## The Four Approaches Compared

All four modes target `N` synchronous worker threads (`--workers N`) fed by `callers` concurrent Tokio tasks on a small Tokio runtime (`--tokio-workers 2`) paced by a separate OS thread (avoiding CPU oversubscription and 1 ms timer-wheel bursts):

| Mode | Implementation | Pool Cap | Queue / Backpressure |
| --- | --- | --- | --- |
| `spawn_blocking (512)` | Bare `tokio::task::spawn_blocking` | Tokio default (`512`) | Unbounded internal `Mutex<VecDeque>` |
| `spawn_blocking (cap)` | Bare `tokio::task::spawn_blocking` | `max_blocking_threads(N)` | Unbounded internal `Mutex<VecDeque>` |
| `sem+spawn_blk (cap)` | `Semaphore(N)::acquire_owned().await` + `spawn_blocking` (permit dropped inside closure) | `max_blocking_threads(N)` | Permit-gated (`N` in flight) |
| `flume (dedicated)` | `N` dedicated `std::thread`s pulling from `flume::bounded(4096)` + `tokio::sync::oneshot` reply | Exactly `N` threads | Bounded async channel (`send_async`) |

Each run measures:
- **Paced RPS sweeps**: `500 ms` warmup + `2 s` sustained measurement per target RPS.
  - `p50 / p95 / p99 us`: handoff round-trip latency (from caller dequeue to sync reply).
  - `e2e p99`: end-to-end latency from scheduled pacer timestamp (captures queueing / coordinated omission when a mode cannot keep up).
  - `OSThrs`: distinct OS worker threads observed executing work during the run.
- **Unpaced `MAX` ceiling**: closed-loop throughput with all `callers` continuously submitting work for `2 s` (after `500 ms` warmup).

---

## Benchmark Results

### 1. Pure Handoff (`work_ns = 0`, `workers = 1`, `callers = 32`)

| Target RPS | Mode | Actual/s | OSThrs | p50 (µs) | p95 (µs) | p99 (µs) | e2e p99 (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | `spawn_blocking (512)` | 10,000 | 31 | 6.9 | 9.6 | 28.2 | 84.8 |
| 10,000 | `spawn_blocking (cap)` | 10,000 | 1 | 6.7 | 8.6 | 11.0 | 27.0 |
| 10,000 | `sem+spawn_blk (cap)` | 10,000 | 1 | 7.0 | 8.9 | 18.4 | 30.6 |
| 10,000 | `flume (dedicated)` | 10,000 | 1 | 7.0 | 8.5 | 12.0 | 28.2 |
| | | | | | | | |
| 50,000 | `spawn_blocking (512)` | 50,000 | 5 | 6.7 | 8.8 | 17.6 | 29.5 |
| 50,000 | `spawn_blocking (cap)` | 50,000 | 1 | 6.7 | 9.2 | 19.4 | 29.0 |
| 50,000 | `sem+spawn_blk (cap)` | 50,000 | 1 | 6.8 | 10.7 | 19.5 | 30.6 |
| 50,000 | `flume (dedicated)` | 50,000 | 1 | 6.0 | 8.9 | 18.6 | 28.1 |
| | | | | | | | |
| 100,000 | `spawn_blocking (512)` | 99,999 | 9 | 6.5 | 11.3 | 19.7 | 28.5 |
| 100,000 | `spawn_blocking (cap)` | 100,000 | 1 | 6.4 | 9.0 | 19.1 | 26.5 |
| 100,000 | `sem+spawn_blk (cap)` | 100,000 | 1 | 6.6 | 16.2 | **58.0** | 64.2 |
| 100,000 | `flume (dedicated)` | 100,000 | 1 | 6.1 | 9.7 | 20.1 | 30.0 |
| | | | | | | | |
| 200,000 | `spawn_blocking (512)` | 199,789 | **47** | **170.3** | 313.1 | **388.5** | **42,920.6** |
| 200,000 | `spawn_blocking (cap)` | 199,999 | 1 | 6.5 | 10.9 | 20.5 | 28.2 |
| 200,000 | `sem+spawn_blk (cap)` | **133,455** | 1 | **238.9** | 266.1 | **299.5** | **1,232,172.2** |
| 200,000 | `flume (dedicated)` | 199,999 | 1 | 6.2 | 10.0 | 19.4 | 26.5 |
| | | | | | | | |
| 300,000 | `spawn_blocking (512)` | **189,368** | **64** | **179.0** | 328.4 | **408.8** | **1,435,079.6** |
| 300,000 | `spawn_blocking (cap)` | 299,998 | 1 | 6.5 | 14.5 | 23.6 | 31.2 |
| 300,000 | `sem+spawn_blk (cap)` | **131,819** | 1 | **242.6** | 266.8 | **288.9** | **3,171,493.8** |
| 300,000 | `flume (dedicated)` | 299,999 | 1 | 6.3 | 14.9 | 26.9 | 37.3 |
| | | | | | | | |
| **MAX** | `spawn_blocking (512)` | **193,553** | **99** | 174.8 | 329.2 | 412.3 | 412.3 |
| **MAX** | `spawn_blocking (cap)` | **2,630,652** | 1 | 11.5 | 20.0 | 28.5 | 28.5 |
| **MAX** | `sem+spawn_blk (cap)` | **156,476** | 1 | 203.1 | 227.5 | 247.9 | 247.9 |
| **MAX** | `flume (dedicated)` | **3,479,856** | 1 | **9.0** | **14.2** | **21.8** | **21.8** |

---

### 2. Pure Handoff (`work_ns = 0`, `workers = 2`, `callers = 32`)

| Target RPS | Mode | Actual/s | OSThrs | p50 (µs) | p95 (µs) | p99 (µs) | e2e p99 (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | `spawn_blocking (512)` | 10,000 | 1 | 6.6 | 8.5 | 11.1 | 28.5 |
| 10,000 | `spawn_blocking (cap)` | 10,000 | 1 | 6.2 | 8.4 | 11.5 | 28.2 |
| 10,000 | `sem+spawn_blk (cap)` | 10,000 | 1 | 6.2 | 8.6 | 14.9 | 29.3 |
| 10,000 | `flume (dedicated)` | 10,000 | 2 | 6.4 | 8.5 | 16.0 | 29.0 |
| | | | | | | | |
| 50,000 | `spawn_blocking (512)` | 50,000 | 14 | 6.7 | 10.6 | 20.7 | 31.8 |
| 50,000 | `spawn_blocking (cap)` | 50,000 | 2 | 6.3 | 9.9 | 19.7 | 31.0 |
| 50,000 | `sem+spawn_blk (cap)` | 50,000 | 2 | 5.7 | 9.9 | 19.8 | 30.5 |
| 50,000 | `flume (dedicated)` | 50,000 | 2 | 6.2 | 8.8 | 18.8 | 30.0 |
| | | | | | | | |
| 100,000 | `spawn_blocking (512)` | 100,000 | 33 | 6.8 | 13.8 | 27.7 | 38.8 |
| 100,000 | `spawn_blocking (cap)` | 100,000 | 2 | 6.3 | 11.9 | 20.4 | 29.1 |
| 100,000 | `sem+spawn_blk (cap)` | 100,000 | 2 | 6.4 | 11.5 | 20.6 | 29.3 |
| 100,000 | `flume (dedicated)` | 100,000 | 2 | 6.2 | 10.5 | 20.8 | 29.9 |
| | | | | | | | |
| 200,000 | `spawn_blocking (512)` | **192,332** | **95** | **175.0** | 325.1 | **407.8** | **101,964.9** |
| 200,000 | `spawn_blocking (cap)` | 199,999 | 2 | 6.7 | 14.4 | 24.0 | 32.5 |
| 200,000 | `sem+spawn_blk (cap)` | 199,999 | 2 | 7.5 | 104.1 | **178.9** | **731.1** |
| 200,000 | `flume (dedicated)` | 199,999 | 2 | 6.4 | 15.4 | 25.5 | 34.4 |
| | | | | | | | |
| 300,000 | `spawn_blocking (512)` | **199,985** | **51** | **169.0** | 315.5 | **396.4** | **1,230,273.3** |
| 300,000 | `spawn_blocking (cap)` | 299,998 | 2 | 7.5 | 21.9 | 34.5 | 43.4 |
| 300,000 | `sem+spawn_blk (cap)` | **253,968** | 2 | **123.3** | 150.1 | **179.2** | **443,881.6** |
| 300,000 | `flume (dedicated)` | 299,999 | 2 | 7.2 | 19.0 | 27.8 | 36.0 |
| | | | | | | | |
| 400,000 | `spawn_blocking (512)` | **194,361** | **63** | **174.1** | 322.7 | **402.1** | **2,614,679.7** |
| 400,000 | `spawn_blocking (cap)` | 399,997 | 2 | 10.4 | 38.0 | 71.0 | **38,453.4** |
| 400,000 | `sem+spawn_blk (cap)` | **253,522** | 2 | **123.2** | 150.6 | **186.1** | **1,428,193.1** |
| 400,000 | `flume (dedicated)` | 399,999 | 2 | **8.2** | **23.3** | **36.3** | **1,928.7** |
| | | | | | | | |
| **MAX** | `spawn_blocking (512)` | **188,474** | **127** | 178.1 | 337.0 | 426.5 | 426.5 |
| **MAX** | `spawn_blocking (cap)` | **2,156,202** | 2 | 12.8 | 29.5 | 39.5 | 39.5 |
| **MAX** | `sem+spawn_blk (cap)` | **255,457** | 2 | 124.5 | 140.7 | 154.6 | 154.6 |
| **MAX** | `flume (dedicated)` | **3,462,679** | 2 | **8.3** | **16.9** | **25.1** | **25.1** |

Notice that at `N = 2` and 400k RPS, `flume (dedicated)` keeps `e2e p99` at **1.9 ms** while `spawn_blocking (cap)` degrades to **38.5 ms** (20× worse), and under closed-loop saturation `flume` delivers **+61% higher throughput** (`3.46M/s` vs `2.16M/s`).

---

### 3. Fast Sync Work (`work_ns = 2000`, `workers = 2`, `callers = 128`)

Simulates fast in-memory / block-cache RocksDB reads (`~2 µs` deterministic CPU work per op, `1,328` xorshift iterations) under high caller concurrency (`128` concurrent tasks):

| Target RPS | Mode | Actual/s | OSThrs | p50 (µs) | p95 (µs) | p99 (µs) | e2e p99 (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 50,000 | `spawn_blocking (512)` | 49,999 | 7 | 7.1 | 11.2 | 19.8 | 32.2 |
| 50,000 | `spawn_blocking (cap)` | 49,999 | 2 | 7.1 | 11.4 | 21.0 | 33.6 |
| 50,000 | `sem+spawn_blk (cap)` | 49,999 | 2 | 7.2 | 11.0 | 20.0 | 32.8 |
| 50,000 | `flume (dedicated)` | 49,999 | 2 | 7.1 | 10.5 | 19.2 | 31.2 |
| | | | | | | | |
| 150,000 | `spawn_blocking (512)` | 149,994 | **46** | 8.9 | 48.9 | **137.1** | 148.9 |
| 150,000 | `spawn_blocking (cap)` | 149,995 | 2 | 8.1 | 21.2 | 37.0 | 48.2 |
| 150,000 | `sem+spawn_blk (cap)` | 149,995 | 2 | 8.3 | 33.2 | **105.9** | 112.5 |
| 150,000 | `flume (dedicated)` | 149,996 | 2 | 8.0 | 24.7 | 55.4 | 72.5 |
| | | | | | | | |
| 300,000 | `spawn_blocking (512)` | **151,971** | **257** | **834.3** | 1,410.0 | **1,804.5** | **2,267,742.7** |
| 300,000 | `spawn_blocking (cap)` | 299,994 | 2 | 24.2 | 74.3 | 103.2 | 112.8 |
| 300,000 | `sem+spawn_blk (cap)` | **198,253** | 2 | **642.5** | 696.8 | **741.5** | **1,267,454.3** |
| 300,000 | `flume (dedicated)` | 299,993 | 2 | 22.0 | 72.6 | 130.6 | 153.0 |
| | | | | | | | |
| **MAX** | `spawn_blocking (512)` | **148,000** | **241** | 755.8 | 1,600.0 | 3,857.8 | 3,857.8 |
| **MAX** | `spawn_blocking (cap)` | **732,455** | 2 | 143.6 | 296.3 | 542.3 | 542.3 |
| **MAX** | `sem+spawn_blk (cap)` | **220,144** | 2 | 572.1 | 649.7 | 1,170.5 | 1,170.5 |
| **MAX** | `flume (dedicated)` | **903,347** | 2 | **138.6** | **150.7** | **223.0** | **223.0** |

At `MAX` with 128 callers and `2 µs` work (theoretical 2-core work-only ceiling is `~1.0M ops/s`), `flume (dedicated)` reaches **903k/s** (~90% of hardware limit) with a flat tail (`p50 138.6 µs / p99 223.0 µs`), whereas `spawn_blocking (cap)` reaches **732k/s** with **2.4× higher p99** (`542.3 µs`), `sem+spawn_blk (cap)` stalls at **220k/s**, and `spawn_blocking (512)` spawns **241 OS threads** and collapses to **148k/s** (`p99 3.86 ms`).

---

## Why Each Approach Behaves This Way

### 1. Why `spawn_blocking (512)` (Tokio default) collapses
Tokio's blocking pool grows on demand up to `max_blocking_threads` (default **512**): whenever `spawn_blocking` is called and no idle thread is sitting in the pool's global `Mutex<VecDeque>`, Tokio spawns a new OS thread. Under bursty or high-QPS workloads (`32–128` callers), dozens to hundreds of threads (`47–257` here) are created and immediately contend on:
- Tokio's single global blocking-pool `Mutex` and condvar wakeups,
- OS scheduler runqueues and context switches, and
- CPU cache-line bouncing across cores.

Adding 100–250 extra threads makes throughput **13×–18× worse** than capping the exact same pool to 1–2 threads.

### 2. Behavior and limitations of `spawn_blocking (cap)`
Capping `max_blocking_threads(N)` without a semaphore lets callers enqueue directly into Tokio's internal blocking queue while the `N` OS threads stay hot and pop tasks back-to-back with zero idle bubble. For simple services with a single blocking workload, a small fixed `max_blocking_threads(N)` is genuinely efficient.

However, for a storage server like `rocksdb-kv`, capped `spawn_blocking` has four structural drawbacks:
1. **Single global pool**: `max_blocking_threads` is runtime-wide — you cannot isolate fast point reads (`read_workers`), fsyncing writes (`write_workers`), and long-running range scans (`scan_workers`).
2. **Unbounded queue**: Tokio's blocking queue provides no async backpressure; overloaded clients grow memory unboundedly.
3. **Higher saturation contention**: Per-call closure boxing and Tokio's single global blocking `Mutex` cost throughput and tail latency at saturation (`2.16M/s` vs `3.46M/s` at `N=2, work_ns=0`; `542 µs` vs `223 µs` p99 at `N=2, work_ns=2000`).
4. **No visibility into sibling queued requests & ephemeral threads**: Callers cannot batch queued requests together, and Tokio tears down idle blocking threads after `thread_keep_alive`.

### 3. Why `sem+spawn_blk (cap)` hits a hard ~130k–255k RPS cliff
A very common instinct when sharing Tokio's blocking pool is to bound per-workload concurrency with `tokio::sync::Semaphore(N)` around `spawn_blocking`. Even with `max_blocking_threads(N)` set, this creates an unavoidable **pipeline bubble** between every consecutive task on a worker:

```text
Sync worker finishes op i
  └─ drops SemaphorePermit
       └─ wakes async caller i+1 on a Tokio worker thread
            └─ Tokio schedules caller i+1
                 └─ caller i+1 calls spawn_blocking(...)
                      └─ pushes closure + signals condvar
                           └─ Sync worker wakes up to run op i+1
```

During that entire cross-thread round-trip (~6.5 µs on Apple M4), the sync worker sits completely idle with nothing queued behind it because the semaphore withheld the next permit until op `i` finished. By Little's Law, with `N = 1` and `work_ns = 0`, throughput is strictly bounded by `1 / 6.5 µs ≈ 154k ops/s` (measured: `156k/s` MAX, saturating at `133k/s` paced). Note also that if `max_blocking_threads` is left at 512, `sem+spawn_blk` suffers the exact same ping-pong cliff *plus* leaks extra OS threads (3–12 threads for `N = 1..2`) whenever a permit drop races ahead of the finishing thread returning to the idle pool.

### 4. Why `flume (dedicated)` worker pools are essential for `rocksdb-kv`
Dedicated OS threads reading from `flume::bounded` channels (`src/store.rs`) combine the highest raw handoff efficiency with capabilities `spawn_blocking` cannot express:
- **Zero-wait opportunistic `Get -> MultiGet` coalescing (`coalesce-multiget`)**: Once a read worker blocks on `rx.recv()` and receives a single-key `Get`, it immediately calls `rx.try_recv()` in a loop to drain up to `max_coalesce_batch` already-queued `Get`s with matching `ReadOpts` into one RocksDB `DB::batched_multi_get_pinned_batch_opt` call — zero artificial delay, unlocking thread-local `io_uring` async batching for single-key cold `O_DIRECT` reads (**+185% / 2.85×** on bare-metal EC2 NVMe; see [`docs/bench-direct-io.md`](bench-direct-io.md)).
- **Persistent thread-local resources**: Long-lived worker threads keep RocksDB's thread-local `liburing` rings (`--features io-uring-multiget`) initialized for the lifetime of the server, and hold pre-built `[ReadOptions; 4]` / `[WriteOptions; 4]` lookup tables with zero per-request C++ FFI allocations.
- **Workload isolation & async backpressure**: Separate bounded queues for reads, writes, and scans apply backpressure naturally via `send_async` without stalling Tokio's async reactor.

---

## Key Takeaways

1. **Leaving Tokio's default 512 blocking pool (`spawn_blocking (512)`) collapses at high QPS**: under load it eagerly spawns **47–257 OS threads** that thrash Tokio's global blocking-pool mutex and the OS scheduler, dropping throughput to **148k–194k ops/s** (a **14×–18× drop** vs. capped `spawn_blocking` / `flume`) with multi-millisecond tail spikes.
2. **`tokio::task::spawn_blocking` with an explicitly capped small pool (`max_blocking_threads(N)`) is efficient for single-op handoffs**: it pipelines queued closures directly onto `N` hot OS threads without stalling between ops, reaching **2.16–2.63M ops/s** on pure handoff and **732k ops/s** with `2 µs` sync work.
3. **Gating `spawn_blocking` with `tokio::sync::Semaphore(N)` (`sem+spawn_blk (cap)`) also stalls at high QPS**: even when `max_blocking_threads(N)` is set, holding the permit until the blocking closure finishes introduces a cross-thread wake/schedule ping-pong (~6.5 µs per op) between consecutive tasks on the same worker, capping throughput at **~133k–156k ops/s** (`N=1`) and **~198k–255k ops/s** (`N=2`).
4. **Dedicated OS worker pools with an async↔sync channel (`flume::bounded` + `oneshot`) perform best overall**: highest throughput (**3.46–3.48M ops/s** pure handoff, **903k ops/s** with `2 µs` work) and tightest tail latency under saturation, while enabling opportunistic `Get -> MultiGet` coalescing, per-workload pool isolation, bounded async backpressure, and persistent thread-local `io_uring` rings.
