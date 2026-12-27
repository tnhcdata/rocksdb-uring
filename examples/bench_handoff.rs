//! Controlled async -> sync handoff microbenchmark without RocksDB or network I/O.
//!
//! Compares four ways to offload a fast synchronous task from Tokio async tasks
//! onto blocking OS threads (targeting `--workers N`, e.g. 1 or 2):
//!
//!   1. `spawn_blocking (512)` — naive `spawn_blocking` with Tokio's default 512 blocking pool (oversubscription)
//!   2. `spawn_blocking (cap)` — `spawn_blocking` with `max_blocking_threads(N)` (sane limited pool)
//!   3. `sem+spawn_blk (cap)`  — `tokio::sync::Semaphore(N)` + `spawn_blocking` with `max_blocking_threads(N)`
//!   4. `flume (dedicated)`    — `N` dedicated OS threads reading from `flume::bounded` + `oneshot` reply
//!
//! Uses a separate OS pacer thread feeding pre-spawned Tokio caller tasks on a
//! small Tokio runtime (`worker_threads = 2`) so the machine is never CPU-saturated
//! and there are no 1 ms timer-wheel bursts. Each RPS level runs a warmup followed
//! by a sustained measurement window (`--secs 3` by default).
//!
//! Usage:
//!   cargo run --release --example bench_handoff
//!   cargo run --release --example bench_handoff -- --workers 1 --callers 128 --work-ns 0
//!   cargo run --release --example bench_handoff -- --workers 2 --callers 128 --work-ns 5000 --secs 3

use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use clap::Parser;
use tokio::sync::{Semaphore, oneshot};

#[derive(Debug, Parser)]
#[command(
    name = "bench_handoff",
    about = "Controlled async -> sync handoff microbenchmark"
)]
struct Args {
    #[arg(long, default_value_t = 1)]
    workers: usize,
    #[arg(long, default_value_t = 2)]
    tokio_workers: usize,
    #[arg(long, default_value_t = 32)]
    callers: usize,
    #[arg(long, default_value_t = 0)]
    work_ns: u64,
    #[arg(long, default_value_t = 500)]
    warmup_ms: u64,
    #[arg(long, default_value_t = 3)]
    secs: u64,
    #[arg(
        long,
        value_delimiter = ',',
        default_values_t = [10_000, 25_000, 50_000, 100_000, 200_000, 300_000, 400_000]
    )]
    rates: Vec<u64>,
}

/// Deterministic, zero-syscall CPU work calibrated to `work_ns`.
#[inline]
fn do_work(mut x: u64, iters: u64) -> u64 {
    for _ in 0..iters {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x = black_box(x);
    }
    black_box(x.wrapping_mul(0x9e37_79b9_7f4a_7c15))
}

fn calibrate_work_iters(work_ns: u64) -> u64 {
    if work_ns == 0 {
        return 0;
    }
    let sample_iters = 2_000_000u64;
    let t0 = Instant::now();
    let _ = do_work(1, sample_iters);
    let elapsed_ns = t0.elapsed().as_nanos().max(1) as f64;
    let iters_per_ns = sample_iters as f64 / elapsed_ns;
    (work_ns as f64 * iters_per_ns).round().max(1.0) as u64
}

#[derive(Clone, Copy)]
enum Mode {
    SpawnBlockingNaive,
    SpawnBlockingCapped,
    SemSpawnBlocking,
    Flume,
}

impl Mode {
    fn label(self) -> &'static str {
        match self {
            Mode::SpawnBlockingNaive => "spawn_blocking (512)",
            Mode::SpawnBlockingCapped => "spawn_blocking (cap)",
            Mode::SemSpawnBlocking => "sem+spawn_blk (cap)",
            Mode::Flume => "flume (dedicated)",
        }
    }
}

static RUN_EPOCH: AtomicUsize = AtomicUsize::new(1);

thread_local! {
    static SEEN_EPOCH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[inline]
fn record_worker_thread(epoch: usize, counter: &AtomicUsize) {
    SEEN_EPOCH.with(|cell| {
        if cell.get() != epoch {
            cell.set(epoch);
            counter.fetch_add(1, Ordering::Relaxed);
        }
    });
}

fn build_runtime(mode: Mode, args: &Args) -> tokio::runtime::Runtime {
    let mut b = tokio::runtime::Builder::new_multi_thread();
    b.worker_threads(args.tokio_workers).enable_all();
    match mode {
        Mode::SpawnBlockingCapped | Mode::SemSpawnBlocking => {
            b.max_blocking_threads(args.workers);
        }
        Mode::SpawnBlockingNaive | Mode::Flume => {}
    }
    b.build().expect("build tokio runtime")
}

struct FlumePool {
    tx: Option<flume::Sender<(u64, oneshot::Sender<u64>)>>,
    handles: Vec<std::thread::JoinHandle<()>>,
}

impl FlumePool {
    fn new(workers: usize, work_iters: u64, epoch: usize, thread_count: Arc<AtomicUsize>) -> Self {
        let (tx, rx) = flume::bounded::<(u64, oneshot::Sender<u64>)>(4096);
        let mut handles = Vec::with_capacity(workers);
        for id in 0..workers {
            let rx = rx.clone();
            let thread_count = Arc::clone(&thread_count);
            handles.push(
                std::thread::Builder::new()
                    .name(format!("flume-sync-{id}"))
                    .spawn(move || {
                        record_worker_thread(epoch, &thread_count);
                        while let Ok((input, reply)) = rx.recv() {
                            let _ = reply.send(do_work(input, work_iters));
                        }
                    })
                    .expect("spawn flume worker"),
            );
        }
        Self {
            tx: Some(tx),
            handles,
        }
    }

    fn sender(&self) -> flume::Sender<(u64, oneshot::Sender<u64>)> {
        self.tx.as_ref().expect("pool active").clone()
    }

    fn shutdown(mut self) {
        drop(self.tx.take());
        for h in self.handles {
            let _ = h.join();
        }
    }
}

struct RunResult {
    achieved_rps: f64,
    os_threads: usize,
    handoff_p50_us: f64,
    handoff_p95_us: f64,
    handoff_p99_us: f64,
    e2e_p99_us: f64,
}

fn percentile(sorted: &[u64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 * pct).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[idx] as f64 / 1000.0
}

fn run_paced(mode: Mode, target_rps: u64, args: &Args, work_iters: u64) -> RunResult {
    let rt = build_runtime(mode, args);
    let epoch = RUN_EPOCH.fetch_add(1, Ordering::Relaxed);
    let thread_count = Arc::new(AtomicUsize::new(0));

    let flume_pool = match mode {
        Mode::Flume => Some(FlumePool::new(
            args.workers,
            work_iters,
            epoch,
            Arc::clone(&thread_count),
        )),
        _ => None,
    };
    let flume_tx = flume_pool.as_ref().map(FlumePool::sender);
    let sem = Arc::new(Semaphore::new(args.workers));

    // Bounded pacing channel: if the system cannot keep up with `target_rps`,
    // backpressure naturally caps achieved RPS instead of OOMing.
    let (pace_tx, pace_rx) = flume::bounded::<(u64, Instant, bool)>(4096);
    let stop_pacer = Arc::new(AtomicBool::new(false));

    let warmup = Duration::from_millis(args.warmup_ms);
    let measure = Duration::from_secs(args.secs);
    let stop_pacer_clone = Arc::clone(&stop_pacer);

    let pacer = std::thread::Builder::new()
        .name("pacer".to_string())
        .spawn(move || {
            let period_ns = 1_000_000_000.0 / target_rps as f64;
            let start = Instant::now();
            let warmup_end = start + warmup;
            let measure_end = warmup_end + measure;
            let mut seq = 0u64;

            loop {
                if stop_pacer_clone.load(Ordering::Relaxed) {
                    break;
                }
                let scheduled = start + Duration::from_nanos((seq as f64 * period_ns) as u64);
                if scheduled >= measure_end {
                    break;
                }

                let mut now = Instant::now();
                while now < scheduled {
                    let rem = scheduled.saturating_duration_since(now);
                    if rem > Duration::from_millis(2) {
                        std::thread::sleep(rem - Duration::from_millis(1));
                    } else {
                        std::hint::spin_loop();
                    }
                    now = Instant::now();
                }

                let record = scheduled >= warmup_end;
                if pace_tx.send((seq, scheduled, record)).is_err() {
                    break;
                }
                seq += 1;
            }
        })
        .expect("spawn pacer");

    let tc_for_async = Arc::clone(&thread_count);
    let (handoff_ns, e2e_ns, measured_elapsed) = rt.block_on(async move {
        let mut set = tokio::task::JoinSet::new();
        let expected_per_caller =
            ((target_rps as usize * args.secs as usize) / args.callers).max(1024);

        for _ in 0..args.callers {
            let rx = pace_rx.clone();
            let flume_tx = flume_tx.clone();
            let sem = Arc::clone(&sem);
            let thread_count = Arc::clone(&tc_for_async);

            set.spawn(async move {
                let mut handoff_lats = Vec::with_capacity(expected_per_caller);
                let mut e2e_lats = Vec::with_capacity(expected_per_caller);
                let mut first_rec: Option<Instant> = None;
                let mut last_rec: Option<Instant> = None;

                while let Ok((seq, scheduled, record)) = rx.recv_async().await {
                    let t0 = Instant::now();
                    let out = match mode {
                        Mode::Flume => {
                            let tx = flume_tx.as_ref().unwrap();
                            let (reply_tx, reply_rx) = oneshot::channel();
                            tx.send_async((seq, reply_tx)).await.expect("flume send");
                            reply_rx.await.expect("flume reply")
                        }
                        Mode::SpawnBlockingNaive | Mode::SpawnBlockingCapped => {
                            let tc = Arc::clone(&thread_count);
                            tokio::task::spawn_blocking(move || {
                                record_worker_thread(epoch, &tc);
                                do_work(seq, work_iters)
                            })
                            .await
                            .expect("spawn_blocking")
                        }
                        Mode::SemSpawnBlocking => {
                            let permit = sem.clone().acquire_owned().await.expect("sem");
                            let tc = Arc::clone(&thread_count);
                            tokio::task::spawn_blocking(move || {
                                let _permit = permit;
                                record_worker_thread(epoch, &tc);
                                do_work(seq, work_iters)
                            })
                            .await
                            .expect("sem spawn_blocking")
                        }
                    };
                    black_box(out);
                    let done = Instant::now();

                    if record {
                        if first_rec.is_none() {
                            first_rec = Some(t0);
                        }
                        last_rec = Some(done);
                        handoff_lats.push(done.duration_since(t0).as_nanos() as u64);
                        e2e_lats.push(done.duration_since(scheduled).as_nanos() as u64);
                    }
                }
                (handoff_lats, e2e_lats, first_rec, last_rec)
            });
        }

        let mut all_handoff = Vec::new();
        let mut all_e2e = Vec::new();
        let mut min_start: Option<Instant> = None;
        let mut max_end: Option<Instant> = None;

        while let Some(res) = set.join_next().await {
            let (h, e, s, end) = res.expect("caller join");
            all_handoff.extend_from_slice(&h);
            all_e2e.extend_from_slice(&e);
            if let Some(s) = s {
                min_start = Some(min_start.map_or(s, |cur| cur.min(s)));
            }
            if let Some(end) = end {
                max_end = Some(max_end.map_or(end, |cur| cur.max(end)));
            }
        }

        let elapsed = match (min_start, max_end) {
            (Some(s), Some(e)) if e > s => e.duration_since(s),
            _ => Duration::from_secs(args.secs),
        };
        (all_handoff, all_e2e, elapsed)
    });

    stop_pacer.store(true, Ordering::Relaxed);
    let _ = pacer.join();
    if let Some(pool) = flume_pool {
        pool.shutdown();
    }
    drop(rt);

    let mut handoff_ns = handoff_ns;
    let mut e2e_ns = e2e_ns;
    handoff_ns.sort_unstable();
    e2e_ns.sort_unstable();

    let completed = handoff_ns.len();
    RunResult {
        achieved_rps: completed as f64 / measured_elapsed.as_secs_f64(),
        os_threads: thread_count.load(Ordering::Relaxed),
        handoff_p50_us: percentile(&handoff_ns, 0.50),
        handoff_p95_us: percentile(&handoff_ns, 0.95),
        handoff_p99_us: percentile(&handoff_ns, 0.99),
        e2e_p99_us: percentile(&e2e_ns, 0.99),
    }
}

fn run_unpaced_ceiling(mode: Mode, args: &Args, work_iters: u64) -> RunResult {
    let rt = build_runtime(mode, args);
    let epoch = RUN_EPOCH.fetch_add(1, Ordering::Relaxed);
    let thread_count = Arc::new(AtomicUsize::new(0));

    let flume_pool = match mode {
        Mode::Flume => Some(FlumePool::new(
            args.workers,
            work_iters,
            epoch,
            Arc::clone(&thread_count),
        )),
        _ => None,
    };
    let flume_tx = flume_pool.as_ref().map(FlumePool::sender);
    let sem = Arc::new(Semaphore::new(args.workers));

    let warmup = Duration::from_millis(args.warmup_ms);
    let measure = Duration::from_secs(args.secs);

    let tc_for_async = Arc::clone(&thread_count);
    let (mut handoff_ns, elapsed) = rt.block_on(async move {
        let start = Instant::now();
        let warmup_end = start + warmup;
        let measure_end = warmup_end + measure;
        let mut set = tokio::task::JoinSet::new();

        for caller_id in 0..args.callers {
            let flume_tx = flume_tx.clone();
            let sem = Arc::clone(&sem);
            let thread_count = Arc::clone(&tc_for_async);
            set.spawn(async move {
                let mut lats = Vec::with_capacity(100_000);
                let mut seq = caller_id as u64;
                loop {
                    let t0 = Instant::now();
                    if t0 >= measure_end {
                        break;
                    }
                    let out = match mode {
                        Mode::Flume => {
                            let tx = flume_tx.as_ref().unwrap();
                            let (reply_tx, reply_rx) = oneshot::channel();
                            tx.send_async((seq, reply_tx)).await.expect("flume send");
                            reply_rx.await.expect("flume reply")
                        }
                        Mode::SpawnBlockingNaive | Mode::SpawnBlockingCapped => {
                            let tc = Arc::clone(&thread_count);
                            tokio::task::spawn_blocking(move || {
                                record_worker_thread(epoch, &tc);
                                do_work(seq, work_iters)
                            })
                            .await
                            .expect("spawn_blocking")
                        }
                        Mode::SemSpawnBlocking => {
                            let permit = sem.clone().acquire_owned().await.expect("sem");
                            let tc = Arc::clone(&thread_count);
                            tokio::task::spawn_blocking(move || {
                                let _permit = permit;
                                record_worker_thread(epoch, &tc);
                                do_work(seq, work_iters)
                            })
                            .await
                            .expect("sem spawn_blocking")
                        }
                    };
                    black_box(out);
                    if t0 >= warmup_end {
                        lats.push(t0.elapsed().as_nanos() as u64);
                    }
                    seq = seq.wrapping_add(1);
                }
                lats
            });
        }

        let mut all = Vec::new();
        while let Some(res) = set.join_next().await {
            all.extend_from_slice(&res.expect("caller join"));
        }
        (all, measure)
    });

    if let Some(pool) = flume_pool {
        pool.shutdown();
    }
    drop(rt);

    handoff_ns.sort_unstable();
    let completed = handoff_ns.len();
    RunResult {
        achieved_rps: completed as f64 / elapsed.as_secs_f64(),
        os_threads: thread_count.load(Ordering::Relaxed),
        handoff_p50_us: percentile(&handoff_ns, 0.50),
        handoff_p95_us: percentile(&handoff_ns, 0.95),
        handoff_p99_us: percentile(&handoff_ns, 0.99),
        e2e_p99_us: percentile(&handoff_ns, 0.99),
    }
}

fn main() {
    let args = Args::parse();
    let work_iters = calibrate_work_iters(args.work_ns);

    println!("=== Async -> Sync Handoff Benchmark ===");
    println!(
        "workers(N)={} | tokio_workers={} | callers={} | work_ns={} ({} iters) | warmup={}ms measure={}s",
        args.workers,
        args.tokio_workers,
        args.callers,
        args.work_ns,
        work_iters,
        args.warmup_ms,
        args.secs,
    );
    println!();
    println!(
        "{:<10} {:<22} {:>10} {:>7} {:>9} {:>9} {:>9} {:>9}",
        "Target RPS", "Mode", "Actual/s", "OSThrs", "p50 us", "p95 us", "p99 us", "e2e p99"
    );
    println!("{}", "-".repeat(93));

    let modes = [
        Mode::SpawnBlockingNaive,
        Mode::SpawnBlockingCapped,
        Mode::SemSpawnBlocking,
        Mode::Flume,
    ];

    for &rate in &args.rates {
        for &mode in &modes {
            let r = run_paced(mode, rate, &args, work_iters);
            println!(
                "{:<10} {:<22} {:>10.0} {:>7} {:>9.1} {:>9.1} {:>9.1} {:>9.1}",
                format!("{rate}"),
                mode.label(),
                r.achieved_rps,
                r.os_threads,
                r.handoff_p50_us,
                r.handoff_p95_us,
                r.handoff_p99_us,
                r.e2e_p99_us,
            );
        }
        println!();
    }

    println!(
        "--- Unpaced max throughput (closed-loop, {} callers) ---",
        args.callers
    );
    for &mode in &modes {
        let r = run_unpaced_ceiling(mode, &args, work_iters);
        println!(
            "{:<10} {:<22} {:>10.0} {:>7} {:>9.1} {:>9.1} {:>9.1} {:>9.1}",
            "MAX",
            mode.label(),
            r.achieved_rps,
            r.os_threads,
            r.handoff_p50_us,
            r.handoff_p95_us,
            r.handoff_p99_us,
            r.e2e_p99_us,
        );
    }
}
