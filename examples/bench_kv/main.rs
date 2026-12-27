//! End-to-end gRPC, Axum HTTP/1.1, and RESP2 benchmark for `rocksdb-kv`
//! (in-process or against an external `--target HOST:PORT` server).
//!
//! In-process mode (default, no `--target`):
//!   Seeds a freshly compacted RocksDB instance with incompressible pseudo-random
//!   values, opens `KvStore::open` with an empty block cache, spawns the selected
//!   protocol server on `127.0.0.1:0`, and runs cold SST, warm cache, and write
//!   benchmarks over real loopback TCP.
//!
//! External mode (`--target HOST:PORT`):
//!   Connects as a pure client to an already-running gRPC, HTTP/1.1, or RESP2
//!   server (e.g. a standalone `rocksdb-kv` process or Apache Kvrocks), seeds
//!   keys over that protocol unless `--skip-seed` is set, and runs the suite.
//!
//! Usage:
//!   # In-process benchmarks (gRPC, HTTP/1.1, RESP2)
//!   cargo run --release --example bench_kv -- --protocol grpc
//!   cargo run --release --example bench_kv -- --protocol http
//!   cargo run --release --example bench_kv -- --protocol resp
//!
//!   # External host:port benchmarks
//!   cargo run --release --example bench_kv -- --protocol grpc --target 127.0.0.1:50051
//!   cargo run --release --example bench_kv -- --protocol http --target 127.0.0.1:8080
//!   cargo run --release --example bench_kv -- --protocol resp --target 127.0.0.1:6379
//!   cargo run --release --example bench_kv -- --protocol resp --target 127.0.0.1:6666 --compact

mod grpc;
mod http;
mod resp;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::{Parser, ValueEnum};
use rocksdb_kv::{KvStore, StoreConfig};
use rust_rocksdb::{BlockBasedOptions, DB, Options, WriteBatch, WriteOptions};
use tempfile::TempDir;

const DEFAULT_MGET_CONCURRENCY_CAP: usize = 64;
const DEFAULT_SCAN_CONCURRENCY_CAP: usize = 16;
const DEFAULT_PUT_CONCURRENCY_CAP: usize = 64;
const DEFAULT_BATCH_WRITE_CONCURRENCY_CAP: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Protocol {
    Grpc,
    Http,
    Resp,
}

#[derive(Debug, Parser)]
#[command(
    name = "bench_kv",
    about = "End-to-end gRPC, HTTP/1.1, and RESP2 benchmark (in-proc or external --target)"
)]
pub struct BenchArgs {
    /// Protocol to benchmark (`resp`, `http`, or `grpc`) in both in-proc and --target modes
    #[arg(long, value_enum, default_value_t = Protocol::Resp, help_heading = "Benchmark")]
    pub protocol: Protocol,

    /// External server host:port (e.g. 127.0.0.1:50051 / :8080 / :6379); omit for local in-proc server
    #[arg(long, help_heading = "External Target")]
    pub target: Option<String>,

    /// Skip seeding when targeting an already-populated external server
    #[arg(long, help_heading = "External Target")]
    pub skip_seed: bool,

    /// Flush memtables & compact SSTs after seeding an external server (gRPC Flush+Compact or RESP2 FLUSHMEMTABLE+COMPACT)
    #[arg(long, help_heading = "External Target")]
    pub compact: bool,

    /// Optional gRPC address used by `--compact` when benchmarking `--protocol http` against an external rocksdb-kv server
    #[arg(long, value_name = "ADDR", help_heading = "External Target")]
    pub admin_grpc: Option<String>,

    #[arg(long, default_value_t = 50_000, help_heading = "Dataset")]
    pub keys: usize,
    #[arg(long, default_value_t = 16, help_heading = "Dataset")]
    pub key_bytes: usize,
    #[arg(long, default_value_t = 1024, help_heading = "Dataset")]
    pub value_bytes: usize,
    #[arg(long, value_name = "PATH", help_heading = "Dataset")]
    pub data_dir: Option<PathBuf>,
    /// Target SST file size in MiB when seeding a local database (default: 64 MiB)
    #[arg(
        long,
        default_value_t = 64,
        value_name = "MIB",
        help_heading = "Dataset"
    )]
    pub sst_target_mb: u64,

    #[arg(long, default_value_t = 20_000, help_heading = "Benchmark")]
    pub get_ops: usize,
    #[arg(long, default_value_t = 2_000, help_heading = "Benchmark")]
    pub mget_ops: usize,
    #[arg(long, default_value_t = 32, help_heading = "Benchmark")]
    pub mget_batch: usize,
    #[arg(long, default_value_t = 500, help_heading = "Benchmark")]
    pub scan_ops: usize,
    #[arg(long, default_value_t = 256, help_heading = "Benchmark")]
    pub scan_limit: u32,
    #[arg(long, default_value_t = 15_000, help_heading = "Benchmark")]
    pub put_ops: usize,
    #[arg(long, default_value_t = 1_500, help_heading = "Benchmark")]
    pub batch_write_ops: usize,
    #[arg(long, default_value_t = 32, help_heading = "Benchmark")]
    pub batch_write_size: usize,
    /// Base client concurrency (used uncapped for single-key Get; capped by default for other workloads)
    #[arg(long, default_value_t = 128, help_heading = "Benchmark")]
    pub concurrency: usize,
    /// Override MultiGet/MGET concurrency (defaults to min(--concurrency, 64))
    #[arg(long, value_name = "N", help_heading = "Benchmark")]
    pub mget_concurrency: Option<usize>,
    /// Override Scan concurrency (gRPC only; defaults to min(--concurrency, 16))
    #[arg(long, value_name = "N", help_heading = "Benchmark")]
    pub scan_concurrency: Option<usize>,
    /// Override Put/SET concurrency (defaults to min(--concurrency, 64))
    #[arg(long, value_name = "N", help_heading = "Benchmark")]
    pub put_concurrency: Option<usize>,
    /// Override WriteBatch/MSET concurrency (defaults to min(--concurrency, 32))
    #[arg(long, value_name = "N", help_heading = "Benchmark")]
    pub batch_write_concurrency: Option<usize>,
    /// Number of pooled HTTP/2 channels (gRPC only)
    #[arg(long, default_value_t = 4, help_heading = "Benchmark")]
    pub channels: usize,

    #[command(flatten)]
    pub store: StoreConfig,
}

impl BenchArgs {
    pub fn get_concurrency(&self) -> usize {
        self.concurrency.min(self.get_ops).max(1)
    }

    pub fn mget_concurrency(&self) -> usize {
        self.mget_concurrency
            .unwrap_or_else(|| self.concurrency.min(DEFAULT_MGET_CONCURRENCY_CAP))
            .min(self.mget_ops)
            .max(1)
    }

    pub fn scan_concurrency(&self) -> usize {
        self.scan_concurrency
            .unwrap_or_else(|| self.concurrency.min(DEFAULT_SCAN_CONCURRENCY_CAP))
            .min(self.scan_ops)
            .max(1)
    }

    pub fn put_concurrency(&self) -> usize {
        self.put_concurrency
            .unwrap_or_else(|| self.concurrency.min(DEFAULT_PUT_CONCURRENCY_CAP))
            .min(self.put_ops)
            .max(1)
    }

    pub fn batch_write_concurrency(&self) -> usize {
        self.batch_write_concurrency
            .unwrap_or_else(|| self.concurrency.min(DEFAULT_BATCH_WRITE_CONCURRENCY_CAP))
            .min(self.batch_write_ops)
            .max(1)
    }

    pub fn format_concurrency_summary(&self) -> String {
        let mut overrides = Vec::new();
        if let Some(n) = self.mget_concurrency {
            overrides.push(format!("mget={n}"));
        }
        if let Some(n) = self.scan_concurrency {
            overrides.push(format!("scan={n}"));
        }
        if let Some(n) = self.put_concurrency {
            overrides.push(format!("put={n}"));
        }
        if let Some(n) = self.batch_write_concurrency {
            overrides.push(format!("batch={n}"));
        }
        let overrides_str = if overrides.is_empty() {
            "none".to_string()
        } else {
            format!("({})", overrides.join(" "))
        };

        let effective = match self.protocol {
            Protocol::Grpc => format!(
                "get={} mget={} scan={} put={} batch={}",
                self.get_concurrency(),
                self.mget_concurrency(),
                self.scan_concurrency(),
                self.put_concurrency(),
                self.batch_write_concurrency(),
            ),
            Protocol::Resp => format!(
                "get={} mget={} put={} batch={}",
                self.get_concurrency(),
                self.mget_concurrency(),
                self.put_concurrency(),
                self.batch_write_concurrency(),
            ),
            Protocol::Http => format!(
                "get={} put={}",
                self.get_concurrency(),
                self.put_concurrency(),
            ),
        };

        format!(
            "concurrency: base={} overrides={} | effective: {}",
            self.concurrency, overrides_str, effective
        )
    }
}

pub struct XorShift64(u64);

impl XorShift64 {
    pub fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    pub fn fill_bytes(&mut self, buf: &mut [u8]) {
        let (chunks, rem) = buf.as_chunks_mut::<8>();
        for chunk in chunks {
            *chunk = self.next_u64().to_le_bytes();
        }
        if !rem.is_empty() {
            let tail = self.next_u64().to_le_bytes();
            rem.copy_from_slice(&tail[..rem.len()]);
        }
    }
}

pub fn format_key(idx: usize, key_bytes: usize) -> Bytes {
    let width = key_bytes - 2;
    Bytes::from(format!("k:{idx:0width$}").into_bytes())
}

pub fn format_put_key(worker: usize, seq: usize, key_bytes: usize) -> Bytes {
    let suffix = format!("{worker:02}:{seq:06}");
    let pad = key_bytes.saturating_sub(2 + suffix.len());
    Bytes::from(format!("w:{}{suffix}", "0".repeat(pad)).into_bytes())
}

pub fn format_batch_key(worker: usize, seq: usize, item: usize, key_bytes: usize) -> Bytes {
    let suffix = format!("{worker:02}:{seq:05}:{item:02}");
    let pad = key_bytes.saturating_sub(2 + suffix.len());
    Bytes::from(format!("b:{}{suffix}", "0".repeat(pad)).into_bytes())
}

pub fn dir_stats(dir: &Path) -> (u64, usize) {
    let mut total_bytes = 0u64;
    let mut sst_files = 0usize;
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            if let Ok(meta) = entry.metadata()
                && meta.is_file()
            {
                total_bytes += meta.len();
                if entry.path().extension().is_some_and(|ext| ext == "sst") {
                    sst_files += 1;
                }
            }
        }
    }
    (total_bytes, sst_files)
}

fn seed_database(
    path: &Path,
    num_keys: usize,
    key_bytes: usize,
    value_bytes: usize,
    sst_target_mb: u64,
    direct_io: bool,
) {
    let mut opts = Options::default();
    opts.create_if_missing(true);
    let target_bytes = sst_target_mb.max(1) * 1024 * 1024;
    opts.set_write_buffer_size(target_bytes as usize);
    opts.set_target_file_size_base(target_bytes);
    opts.set_max_background_jobs(4);
    if direct_io {
        // Avoid populating the OS page cache / macOS UBC during seeding so
        // cold-SST benchmarks actually hit storage even on macOS.
        opts.set_use_direct_io_for_flush_and_compaction(true);
    }

    let mut bb = BlockBasedOptions::default();
    bb.set_bloom_filter(10.0, false);
    opts.set_block_based_table_factory(&bb);

    let db = DB::open(&opts, path).expect("open db for seeding");
    let mut wo = WriteOptions::default();
    wo.disable_wal(true);

    let mut rng = XorShift64::new(0x5eed_cafe_beef_1234);
    let mut val_buf = vec![0u8; value_bytes];
    let mut wb = WriteBatch::default();

    for i in 0..num_keys {
        rng.fill_bytes(&mut val_buf);
        wb.put(format_key(i, key_bytes), &val_buf);
        if wb.len() >= 1_000 {
            db.write_opt(&wb, &wo).expect("seed write_batch");
            wb.clear();
        }
    }
    if !wb.is_empty() {
        db.write_opt(&wb, &wo).expect("seed final write_batch");
    }

    db.flush().expect("flush");
    // Compact to SST levels so reads hit real SST files (not memtables).
    db.compact_range(None::<&[u8]>, None::<&[u8]>);
    drop(db);
}

pub struct BenchStats {
    pub name: &'static str,
    pub concurrency: usize,
    pub elapsed: Duration,
    pub rpcs: usize,
    pub keys: usize,
    pub bytes: usize,
    pub latencies_us: Vec<u64>,
}

impl BenchStats {
    pub fn print_row(&mut self) {
        self.latencies_us.sort_unstable();
        let secs = self.elapsed.as_secs_f64();
        let rpcs_s = self.rpcs as f64 / secs;
        let keys_s = self.keys as f64 / secs;
        let mb_s = (self.bytes as f64 / (1024.0 * 1024.0)) / secs;
        let p50 = percentile(&self.latencies_us, 0.50);
        let p95 = percentile(&self.latencies_us, 0.95);
        let p99 = percentile(&self.latencies_us, 0.99);

        println!(
            "{:<30} {:>5} {:>10.0} {:>11.0} {:>9.1} {:>8.2} {:>8.2} {:>8.2}",
            self.name,
            self.concurrency,
            rpcs_s,
            keys_s,
            mb_s,
            p50 as f64 / 1000.0,
            p95 as f64 / 1000.0,
            p99 as f64 / 1000.0,
        );
    }
}

fn percentile(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as f64 * pct).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[idx]
}

pub fn print_table_header(op_col: &str) {
    println!(
        "{:<30} {:>5} {:>10} {:>11} {:>9} {:>8} {:>8} {:>8}",
        "Workload", "Conc", op_col, "Keys/s", "MB/s", "p50 ms", "p95 ms", "p99 ms"
    );
    println!("{}", "-".repeat(96));
}

pub fn print_local_banner(
    title: &str,
    args: &BenchArgs,
    disk_bytes: u64,
    sst_files: usize,
    seed_elapsed: Duration,
    extra: &str,
) {
    let cfg = args.store;
    println!("=== {title} ===");
    println!(
        "os={} arch={} | features: coalesce_multiget={} io_uring_multiget={} io_uring_coroutines={}",
        std::env::consts::OS,
        std::env::consts::ARCH,
        cfg!(feature = "coalesce-multiget"),
        cfg!(feature = "io-uring-multiget"),
        cfg!(feature = "io-uring-coroutines"),
    );
    println!(
        "dataset: {} keys x ({} B key + {} B val) ({:.1} MiB on disk across {} SST files, seeded in {:.2}s)",
        args.keys,
        args.key_bytes,
        args.value_bytes,
        disk_bytes as f64 / (1024.0 * 1024.0),
        sst_files,
        seed_elapsed.as_secs_f64(),
    );
    println!(
        "config: read_workers={} write_workers={} scan_workers={} max_coalesce={} block_cache={}MiB direct_reads={} direct_flush_compaction={}{extra}",
        cfg.read_workers,
        cfg.write_workers,
        cfg.scan_workers,
        cfg.max_coalesce_batch,
        cfg.block_cache_mb,
        cfg.direct_reads,
        cfg.direct_flush_compaction,
    );
    println!("{}", args.format_concurrency_summary());
    println!();
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = BenchArgs::parse();
    assert!(args.key_bytes >= 10, "--key-bytes must be >= 10");

    if let Some(ref target) = args.target {
        match args.protocol {
            Protocol::Grpc => grpc::run_external(&args, target).await,
            Protocol::Http => http::run_external(&args, target).await,
            Protocol::Resp => resp::run_external(&args, target).await,
        }
        return Ok(());
    }

    let _temp_dir: Option<TempDir>;
    let db_path = match &args.data_dir {
        Some(path) => {
            std::fs::create_dir_all(path)?;
            _temp_dir = None;
            path.clone()
        }
        None => {
            let td = TempDir::new()?;
            let p = td.path().to_path_buf();
            _temp_dir = Some(td);
            p
        }
    };

    let seed_start = Instant::now();
    seed_database(
        &db_path,
        args.keys,
        args.key_bytes,
        args.value_bytes,
        args.sst_target_mb,
        args.store.direct_reads || args.store.direct_flush_compaction,
    );
    let seed_elapsed = seed_start.elapsed();
    let (disk_bytes, sst_files) = dir_stats(&db_path);

    // Reopen fresh DB via KvStore::open so block cache starts empty for cold SST tests.
    let store = KvStore::open(&db_path, args.store)?;

    match args.protocol {
        Protocol::Grpc => {
            grpc::run_local(&args, store.clone(), disk_bytes, sst_files, seed_elapsed).await?;
        }
        Protocol::Http => {
            http::run_local(&args, store.clone(), disk_bytes, sst_files, seed_elapsed).await?;
        }
        Protocol::Resp => {
            resp::run_local(&args, store.clone(), disk_bytes, sst_files, seed_elapsed).await?;
        }
    }

    store.shutdown();
    Ok(())
}
